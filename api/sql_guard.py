"""Validate user SQL before it reaches Spark: one read-only query over allowlisted relations,
using allowlisted functions only.

This narrows what the API accepts. It is NOT a security boundary: sqlglot and Spark parse
SQL independently and may disagree, the allowlist grants read access to every listed
relation, and expensive queries are bounded only by the timeout. See docs/technical-reference.md "HTTP API".
"""

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import OptimizeError, ParseError, TokenError
from sqlglot.optimizer.scope import traverse_scope

MAX_SQL_CHARS = 10_000

RELATIONS = frozenset({
    "heart_rate", "steps", "sleep_stages",                                    # tables
    "hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions",      # views
})

# Function names as Spark renders them (sqlglot may normalise e.g. timestampadd -> DATE_ADD).
FUNCTIONS = frozenset("""
    COUNT COUNT_IF SUM AVG MIN MAX MEDIAN PERCENTILE PERCENTILE_APPROX APPROX_PERCENTILE
    STDDEV STDDEV_POP STDDEV_SAMP VARIANCE VAR_POP VAR_SAMP MIN_BY MAX_BY ANY_VALUE FIRST LAST
    APPROX_COUNT_DISTINCT COLLECT_LIST COLLECT_SET
    ROW_NUMBER RANK DENSE_RANK PERCENT_RANK CUME_DIST NTILE LAG LEAD FIRST_VALUE LAST_VALUE
    COALESCE NULLIF NVL IFNULL IF CAST TRY_CAST GREATEST LEAST
    ABS ROUND BROUND FLOOR CEIL CEILING SQRT POWER POW EXP LN LOG LOG10 MOD SIGN
    DATE_TRUNC TRUNC TO_DATE TO_TIMESTAMP DATE DATE_ADD DATE_SUB DATEADD DATEDIFF DATE_DIFF
    TIMESTAMPADD TIMESTAMPDIFF TIMESTAMP_ADD DATE_FORMAT EXTRACT YEAR QUARTER MONTH DAY DAYOFMONTH
    DAYOFWEEK DAYOFYEAR WEEKOFYEAR HOUR MINUTE SECOND CURRENT_DATE CURRENT_TIMESTAMP NOW
    MAKE_DATE MAKE_TIMESTAMP MAKE_INTERVAL UNIX_MICROS UNIX_MILLIS UNIX_SECONDS UNIX_TIMESTAMP
    FROM_UNIXTIME TIMESTAMP_MICROS TIMESTAMP_SECONDS LAST_DAY NEXT_DAY ADD_MONTHS MONTHS_BETWEEN
    SEQUENCE EXPLODE POSEXPLODE
    CONCAT CONCAT_WS LOWER UPPER LCASE UCASE SUBSTR SUBSTRING LENGTH TRIM LTRIM RTRIM REPLACE
    STARTSWITH ENDSWITH CONTAINS LPAD RPAD LEFT RIGHT FORMAT_NUMBER
""".split())

READ_ONLY_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except, exp.Subquery)
FORBIDDEN_NODES = (exp.DDL, exp.DML, exp.Command, exp.Set, exp.Use, exp.Cache, exp.Uncache,
                   exp.Describe, exp.Transaction, exp.Commit, exp.Rollback, exp.LoadData, exp.Copy)
_FUNCTION_CALL_NAME = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*\(")


class GuardError(ValueError):
    """A rejected query: machine-readable `code`, human `message`, and the HTTP `status` to return."""

    def __init__(self, code: str, message: str, status: int):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def validate(sql: str, catalog: str = "lake", namespace: str = "health") -> exp.Expression:
    """Return the parsed statement, or raise GuardError."""
    if len(sql) > MAX_SQL_CHARS:
        raise GuardError("invalid_sql", f"SQL longer than {MAX_SQL_CHARS} characters", 400)
    try:
        statements = [parsed for parsed in sqlglot.parse(sql, read="spark")
                      if parsed is not None and not isinstance(parsed, exp.Semicolon)]
    except (ParseError, TokenError) as error:
        raise GuardError("invalid_sql", f"could not parse SQL: {str(error).splitlines()[0][:200]}", 400) from None
    if not statements:
        raise GuardError("invalid_sql", "no SQL statement found", 400)
    if len(statements) > 1:
        raise GuardError("multiple_statements", "only a single statement is allowed", 400)
    statement = statements[0]

    if not isinstance(statement, READ_ONLY_ROOTS) or statement.find(*FORBIDDEN_NODES):
        raise GuardError("forbidden_statement", "only read-only SELECT queries are allowed", 403)
    _check_relations(statement, catalog, namespace)
    _check_functions(statement)
    return statement


def _check_relations(statement: exp.Expression, catalog: str, namespace: str) -> None:
    """Every relation must be a CTE in scope or an allowlisted relation of the configured namespace."""
    try:
        scopes = list(traverse_scope(statement))
    except OptimizeError as error:
        raise GuardError("invalid_sql", f"could not resolve query scopes: {error}", 400) from None
    cte_references = set()
    for scope in scopes:
        for table in scope.tables:
            # An unqualified name that matches a CTE visible in this scope refers to the CTE
            # (shadowing a real relation). Its own body is validated in its own scope.
            if not table.db and not table.catalog and table.name in scope.cte_sources:
                cte_references.add(id(table))
    for table in statement.find_all(exp.Table):  # every other relation, at any depth
        if id(table) in cte_references:
            continue
        _check_table(table, catalog, namespace)


def _check_table(table: exp.Table, catalog: str, namespace: str) -> None:
    if not isinstance(table.this, exp.Identifier):
        raise GuardError("forbidden_object", "table-valued functions and nested paths are not allowed", 403)
    name = table.name.lower()
    qualified = ".".join(part for part in (table.catalog, table.db, table.name) if part)
    wrong_catalog = bool(table.catalog) and table.catalog.lower() != catalog
    wrong_namespace = bool(table.db) and table.db.lower() != namespace
    catalog_without_namespace = bool(table.catalog) and not table.db
    if wrong_catalog or wrong_namespace or catalog_without_namespace or name not in RELATIONS:
        raise GuardError("forbidden_object",
                         f"relation {qualified!r} is not allowed; use one of {sorted(RELATIONS)} "
                         f"in {catalog}.{namespace}", 403)


def _check_functions(statement: exp.Expression) -> None:
    for function in statement.find_all(exp.Func):
        if isinstance(function, exp.Anonymous):
            name = function.name.upper()
        else:
            match = _FUNCTION_CALL_NAME.match(function.sql(dialect="spark"))
            if not match:
                continue  # rendered as an operator or keyword (e.g. CURRENT_DATE), not a call
            name = match.group(1).upper()
        if name not in FUNCTIONS:
            raise GuardError("forbidden_function", f"function {name} is not allowed", 403)

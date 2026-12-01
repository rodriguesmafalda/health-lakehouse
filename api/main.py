"""HTTP query API over Spark Connect: validated read-only SQL, parameterized analytical
templates, and (optionally) natural-language questions translated by an LLM.

A trusted local demonstration over synthetic data, not a production security boundary:
there is no authentication, and SQL validation is a narrowing filter, not isolation.
"""

import asyncio
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

# query_templates.py lives in scripts/ (the CLI) and is copied next to api/ in the API image, so the HTTP API,
# the CLI and the evaluation runner share one set of query templates and parameter validation. It is not part of
# this package, hence the path entry; it must come before the imports below because natural_language uses it too.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))

import natural_language  # noqa: E402
import query_templates  # noqa: E402
import sql_guard  # noqa: E402
from llm_client import LlmClient, LlmError, create_llm_client  # noqa: E402
from query_engine import Engine, EngineError  # noqa: E402

SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql")
VIEWS = ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions")
TABLES = ("heart_rate", "steps", "sleep_stages")
LATEST_DATA_DATE_CACHE_S = 300

log = logging.getLogger("api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def _optional_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


@dataclass
class Settings:
    remote: str = os.environ.get("SPARK_REMOTE", "sc://spark-connect:15002")
    namespace: str = os.environ.get("API_NAMESPACE", "lake.health")
    default_rows: int = int(os.environ.get("API_DEFAULT_ROWS", "1000"))
    max_rows: int = int(os.environ.get("API_MAX_ROWS", "10000"))
    query_timeout_s: float = float(os.environ.get("API_QUERY_TIMEOUT_S", "30"))
    max_query_timeout_s: float = float(os.environ.get("API_MAX_TIMEOUT_S", "120"))
    max_concurrent_queries: int = int(os.environ.get("API_MAX_CONCURRENT", "2"))
    cancel_grace_s: float = float(os.environ.get("API_CANCEL_GRACE_S", "10"))
    health_timeout_s: float = 5.0
    # Natural-language questions: one deadline covers generation, repair and execution.
    ask_timeout_s: float = float(os.environ.get("ASK_TIMEOUT_S", "90"))
    max_concurrent_questions: int = int(os.environ.get("ASK_MAX_CONCURRENT", "1"))
    plan_repair_attempts: int = int(os.environ.get("ASK_REPAIR_ATTEMPTS", "1"))
    # Fixed "today" for reproducible evaluation. Unset: the current UTC date.
    today: date | None = _optional_date(os.environ.get("ASK_TODAY"))


class ApiError(Exception):
    def __init__(self, code: str, message: str, status: int, details: dict | None = None):
        super().__init__(message)
        self.code, self.message, self.status, self.details = code, message, status, details or {}


class QueryRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=sql_guard.MAX_SQL_CHARS)
    max_rows: int | None = Field(default=None, ge=1)
    timeout_s: float | None = Field(default=None, gt=0)


class TemplateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=32)
    params: dict[str, str | int | None] = Field(default_factory=dict)
    max_rows: int | None = Field(default=None, ge=1)
    timeout_s: float | None = Field(default=None, gt=0)


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=natural_language.QUESTION_MAX_CHARS)
    max_rows: int | None = Field(default=None, ge=1)


PLAN_STATUS_TO_RESPONSE_STATUS = {
    "query": "answered", "clarify": "clarification_needed", "unsupported": "unsupported"}


def error_body(code: str, message: str, details: dict | list | None = None) -> dict:
    return {"error": {"code": code, "message": message, "details": details or {}}}


def leading_comment_lines(path: str) -> list[str]:
    """The `--` comment block at the top of a SQL file (its documentation)."""
    lines = []
    with open(path) as sql_file:
        for line in sql_file:
            if not line.startswith("--"):
                if lines:
                    break
                continue
            text = line[2:].strip()
            if text:
                lines.append(text)
    return lines


def create_app(settings: Settings | None = None, engine: Engine | None = None,
               llm_client: LlmClient | None = None, use_configured_llm: bool = True) -> FastAPI:
    settings = settings or Settings()
    engine = engine or Engine(settings.remote, settings.namespace)
    if llm_client is None and use_configured_llm:
        llm_client = create_llm_client()
    catalog, schema_name = settings.namespace.split(".", 1)

    app = FastAPI(title="Health lakehouse query API", version="1")
    app.state.settings, app.state.engine, app.state.llm_client = settings, engine, llm_client
    app.state.schema = None
    app.state.system_prompt = None
    app.state.latest_data_date = None
    app.state.latest_data_date_checked_at = 0.0
    query_slots = asyncio.Semaphore(settings.max_concurrent_queries)
    question_slots = asyncio.Semaphore(settings.max_concurrent_questions)

    # ------------------------------------------------------------------ errors

    @app.exception_handler(ApiError)
    async def handle_api_error(_: Request, error: ApiError):
        return JSONResponse(error_body(error.code, error.message, error.details), status_code=error.status)

    @app.exception_handler(sql_guard.GuardError)
    async def handle_guard_error(_: Request, error: sql_guard.GuardError):
        return JSONResponse(error_body(error.code, error.message), status_code=error.status)

    @app.exception_handler(EngineError)
    async def handle_engine_error(_: Request, error: EngineError):
        return JSONResponse(error_body(error.code, error.message), status_code=error.status)

    @app.exception_handler(LlmError)
    async def handle_llm_error(_: Request, error: LlmError):
        return JSONResponse(error_body(error.code, error.message), status_code=error.status)

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(_: Request, error: RequestValidationError):
        # Report where the request is wrong, without echoing the submitted values back.
        problems = [{"field": ".".join(str(part) for part in problem.get("loc", ())), "message": problem.get("msg", "")}
                    for problem in error.errors()]
        return JSONResponse(error_body("invalid_request", "request body is invalid", {"errors": problems}),
                            status_code=400)

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_error(_: Request, error: StarletteHTTPException):
        code = {404: "not_found", 405: "method_not_allowed"}.get(error.status_code, "http_error")
        return JSONResponse(error_body(code, str(error.detail)), status_code=error.status_code)

    @app.exception_handler(Exception)
    async def handle_unexpected_error(_: Request, error: Exception):
        log.exception("unexpected error")  # details stay in the server log
        return JSONResponse(error_body("internal_error", "internal error"), status_code=500)

    # ------------------------------------------------------------------ bounded execution

    def resolve_limits(max_rows: int | None, timeout_s: float | None) -> tuple[int, float]:
        row_limit = max_rows or settings.default_rows
        if row_limit > settings.max_rows:
            raise ApiError("invalid_request", f"max_rows must be <= {settings.max_rows}", 400)
        timeout = timeout_s or settings.query_timeout_s
        if timeout > settings.max_query_timeout_s:
            raise ApiError("invalid_request", f"timeout_s must be <= {settings.max_query_timeout_s}", 400)
        return row_limit, timeout

    async def run_query_bounded(sql: str, arguments: dict | None, row_limit: int, timeout_s: float) -> dict:
        """Run one query with a timeout, server-side cancellation and a concurrency slot."""
        if query_slots.locked():
            raise ApiError("too_many_concurrent_queries",
                           f"at most {settings.max_concurrent_queries} concurrent queries", 429)
        if not await asyncio.to_thread(engine.reachable):
            engine.reset()  # a restarted server will not know the old session
            raise ApiError("engine_unavailable", "query engine is not reachable", 503)

        await query_slots.acquire()
        operation_tag = f"api-{uuid.uuid4().hex}"
        started = time.monotonic()
        deadline = started + timeout_s  # also bounds the engine's single reconnect retry
        worker = asyncio.ensure_future(
            asyncio.to_thread(engine.execute, sql, arguments, row_limit, operation_tag, deadline))
        # The slot is released only when the worker thread returns, never on timeout alone:
        # a query that ignores the interrupt keeps occupying its slot.
        worker.add_done_callback(lambda finished: _release_slot(query_slots, finished))
        try:
            result = await asyncio.wait_for(asyncio.shield(worker), timeout_s)
        except TimeoutError:
            interrupted_operations = await asyncio.wait_for(
                asyncio.to_thread(engine.interrupt, operation_tag), settings.cancel_grace_s)
            worker_finished = await _wait_briefly(worker, settings.cancel_grace_s)
            raise ApiError("timeout", f"query exceeded {timeout_s:.1f} s", 504, {
                "request_id": operation_tag, "cancel_requested": True,
                "operations_interrupted": len(interrupted_operations), "worker_finished": worker_finished}) from None

        return {"columns": result.columns, "rows": result.rows, "row_count": len(result.rows),
                "truncated": result.truncated, "max_rows": row_limit,
                "duration_ms": round((time.monotonic() - started) * 1000), "request_id": operation_tag}

    async def generate_plan_bounded(user_message: str, deadline: float) -> str:
        """One LLM call within the question's deadline and the question concurrency limit."""
        if question_slots.locked():
            raise ApiError("too_many_concurrent_questions",
                           f"at most {settings.max_concurrent_questions} concurrent questions", 429)
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0:
            raise ApiError("timeout", "the question deadline passed before the model was called", 504)

        await question_slots.acquire()
        worker = asyncio.ensure_future(asyncio.to_thread(
            llm_client.generate_json, app.state.system_prompt, user_message, natural_language.PLAN_JSON_SCHEMA, remaining_s))
        worker.add_done_callback(lambda finished: _release_slot(question_slots, finished))
        try:
            # The client's own timeout (remaining_s) normally fires first; the margin covers thread start-up.
            return await asyncio.wait_for(asyncio.shield(worker), remaining_s + 2)
        except TimeoutError:
            raise ApiError("llm_timeout", "the model did not respond within the question deadline", 504) from None

    # ------------------------------------------------------------------ metadata

    def build_schema() -> dict:
        spark = engine.session()
        relations = []
        for kind, names in (("view", VIEWS), ("table", TABLES)):
            for name in names:
                description_rows = spark.sql(f"DESCRIBE TABLE EXTENDED {settings.namespace}.{name}").collect()
                relations.append(_describe_relation(name, kind, description_rows))
        template_descriptions = []
        for template_name, (file_name, required, optional) in query_templates.QUERIES.items():
            template_descriptions.append({
                "name": template_name, "file": file_name, "required": list(required), "optional": list(optional),
                "description": leading_comment_lines(os.path.join(SQL_DIR, "queries", file_name))})
        return {
            "namespace": settings.namespace,
            "conventions": leading_comment_lines(os.path.join(SQL_DIR, "views.sql")),
            "objects": relations,
            "templates": template_descriptions,
            "limits": {"default_rows": settings.default_rows, "max_rows": settings.max_rows,
                       "timeout_s": settings.query_timeout_s, "max_concurrent": settings.max_concurrent_queries,
                       "max_sql_chars": sql_guard.MAX_SQL_CHARS,
                       "note": "LIMIT and max_rows cap returned rows, not data scanned."},
        }

    async def get_schema() -> dict:
        if app.state.schema is None:
            app.state.schema = await asyncio.wait_for(asyncio.to_thread(build_schema), settings.query_timeout_s)
        return app.state.schema

    async def get_latest_data_date(deadline: float) -> date | None:
        """Latest UTC date with heart-rate data, cached briefly. Used to resolve 'the latest day'."""
        cache_age_s = time.monotonic() - app.state.latest_data_date_checked_at
        if app.state.latest_data_date is not None and cache_age_s < LATEST_DATA_DATE_CACHE_S:
            return app.state.latest_data_date
        timeout_s = min(10.0, max(1.0, deadline - time.monotonic()))
        try:
            # max() on an Iceberg column is answered from file metadata, not a full scan.
            result = await run_query_bounded(
                f"SELECT CAST(max(event_time) AS DATE) AS latest FROM {settings.namespace}.heart_rate",
                None, 1, timeout_s)
        except (ApiError, EngineError) as error:
            log.warning("latest data date unavailable: %s", error)
            return None
        latest_value = result["rows"][0][0] if result["rows"] else None
        app.state.latest_data_date = date.fromisoformat(latest_value) if latest_value else None
        app.state.latest_data_date_checked_at = time.monotonic()
        return app.state.latest_data_date

    # ------------------------------------------------------------------ routes

    @app.get("/health")
    async def health():
        if not await asyncio.to_thread(engine.reachable):
            raise ApiError("engine_unavailable", "query engine is not reachable", 503)
        try:
            version = await asyncio.wait_for(asyncio.to_thread(engine.version), settings.health_timeout_s)
        except TimeoutError:
            raise ApiError("engine_unavailable", "query engine did not respond", 503) from None
        return {"status": "ok", "engine": "spark-connect", "spark_version": version,
                "namespace": settings.namespace, "natural_language": llm_client is not None}

    @app.get("/schema")
    async def schema():
        return await get_schema()

    @app.post("/query")
    async def run_sql_query(body: QueryRequest):
        sql_guard.validate(body.sql, catalog=catalog, namespace=schema_name)
        row_limit, timeout_s = resolve_limits(body.max_rows, body.timeout_s)
        return await run_query_bounded(body.sql, None, row_limit, timeout_s)

    @app.post("/query/template")
    async def run_template_query(body: TemplateRequest):
        if body.name not in query_templates.QUERIES:
            raise ApiError("unknown_template", f"unknown template {body.name!r}", 404,
                           {"available": sorted(query_templates.QUERIES)})
        raw_parameters = {name: str(value) for name, value in body.params.items() if value is not None}
        try:
            bound_parameters = query_templates.parse_params(body.name, raw_parameters)
        except ValueError as error:
            raise ApiError("invalid_parameters", str(error), 400) from None
        row_limit, timeout_s = resolve_limits(body.max_rows, body.timeout_s)
        result = await run_query_bounded(query_templates.sql_for(body.name, settings.namespace), bound_parameters,
                                         row_limit, timeout_s)
        return {**result, "template": body.name}

    @app.post("/ask")
    async def ask(body: AskRequest):
        if llm_client is None:
            raise ApiError("llm_disabled", "natural-language questions are disabled (set LLM_PROVIDER)", 503)
        started = time.monotonic()
        deadline = started + settings.ask_timeout_s
        row_limit, _ = resolve_limits(body.max_rows, None)

        if app.state.system_prompt is None:
            app.state.system_prompt = natural_language.build_system_prompt(await get_schema())
        today = settings.today or datetime.now(UTC).date()
        latest_data_date = await get_latest_data_date(deadline)

        plan, resolved_query, attempts, llm_latency_ms = await plan_question(
            body.question, today, latest_data_date, deadline)

        response = {
            "status": PLAN_STATUS_TO_RESPONSE_STATUS[plan.status],
            "question": body.question,
            "plan": natural_language.describe_resolved_query(resolved_query),
            "sql": resolved_query.sql if resolved_query else None,
            "assumptions": plan.assumptions,
            "message": plan.message,
            "result": None,
            "context": {"today": today.isoformat(),
                        "latest_data_date": latest_data_date.isoformat() if latest_data_date else None},
            "llm": {"provider": llm_client.provider, "model": llm_client.model,
                    "attempts": attempts, "latency_ms": llm_latency_ms},
        }
        if resolved_query is None:
            return response

        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0:
            raise ApiError("timeout", "the question deadline passed before the query could run", 504)
        response["result"] = await run_query_bounded(
            resolved_query.sql, resolved_query.arguments, row_limit, min(remaining_s, settings.max_query_timeout_s))
        return response

    async def plan_question(question: str, today: date, latest_data_date: date | None,
                            deadline: float) -> tuple[natural_language.QueryPlan, natural_language.ResolvedQuery | None, int, int]:
        """Ask the model for a plan; on an unusable plan, give it one bounded chance to repair it."""
        maximum_attempts = 1 + settings.plan_repair_attempts
        feedback = None
        llm_latency_ms = 0
        last_problem: natural_language.PlanError | None = None
        for attempt in range(1, maximum_attempts + 1):
            user_message = natural_language.build_user_message(question, today, latest_data_date, feedback)
            call_started = time.monotonic()
            raw_output = await generate_plan_bounded(user_message, deadline)
            llm_latency_ms += round((time.monotonic() - call_started) * 1000)
            try:
                plan = natural_language.parse_plan(raw_output)
                resolved_query = natural_language.resolve_plan(plan, settings.namespace) if plan.status == "query" else None
                return plan, resolved_query, attempt, llm_latency_ms
            except natural_language.PlanError as problem:
                log.info("plan rejected attempt=%d code=%s", attempt, problem.code)
                last_problem = problem
                feedback = problem.feedback
        raise ApiError(last_problem.code, last_problem.message, 422, {**last_problem.details, "attempts": maximum_attempts})

    return app


def _release_slot(slots: asyncio.Semaphore, finished_worker: asyncio.Future) -> None:
    slots.release()
    if not finished_worker.cancelled():
        finished_worker.exception()  # mark the exception as retrieved (it was raised to the caller already)


async def _wait_briefly(worker: asyncio.Future, seconds: float) -> bool:
    """Whether the worker finished within `seconds` (with a result or the expected cancellation error)."""
    try:
        await asyncio.wait_for(asyncio.shield(worker), seconds)
    except TimeoutError:
        return False
    except Exception:  # noqa: BLE001 - after an interrupt, a cancellation error is the expected outcome
        return True
    return True


def _describe_relation(name: str, kind: str, description_rows: list) -> dict:
    """Columns (name, type, comment) and the relation comment from DESCRIBE TABLE EXTENDED output."""
    columns, relation_comment, reading_columns = [], None, True
    for description_row in description_rows:
        if not description_row.col_name or description_row.col_name.startswith("#"):
            reading_columns = False  # the column list ends at the first blank or '#' section row
            continue
        if reading_columns:
            columns.append({"name": description_row.col_name, "type": description_row.data_type,
                            "description": description_row.comment})
        elif description_row.col_name == "Comment":
            relation_comment = description_row.data_type
    return {"name": name, "kind": kind, "description": relation_comment, "columns": columns}


app = create_app()  # no I/O at import: the Spark Connect session is created on first use

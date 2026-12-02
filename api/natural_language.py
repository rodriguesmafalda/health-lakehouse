"""Natural-language questions -> a validated query plan -> SQL ready for the shared engine.

The model never runs anything. It returns a structured plan: either a trusted analytical
template with parameters, or raw SQL. Template parameters are validated with the same
parser as the CLI and /query/template, and raw SQL must pass the SQL guard. Anything else
is rejected before execution.

The prompt is assembled from the existing semantic metadata served by /schema (the
views.sql conventions, view and column comments, and query-file headers), plus the rules
below. There is no second semantic model.
"""

from dataclasses import dataclass
from datetime import date
from typing import Literal

from pydantic import BaseModel, ValidationError

import sql_guard
import query_templates

QUESTION_MAX_CHARS = 500
SYSTEM_PROMPT_MAX_CHARS = 40_000   # roughly 10k tokens; checked when the prompt is built
RAW_OUTPUT_MAX_CHARS = 20_000      # longer model output is rejected without parsing

# JSON Schema for the model's output. Written out explicitly (not generated) so that it stays
# within what strict structured-output modes accept: every field required, no extra keys,
# optional values expressed as null.
PLAN_JSON_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["status", "template_name", "template_parameters", "sql", "assumptions", "message"],
    "properties": {
        "status": {"type": "string", "enum": ["query", "clarify", "unsupported"]},
        "template_name": {"anyOf": [{"type": "string", "enum": sorted(query_templates.QUERIES)}, {"type": "null"}]},
        "template_parameters": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["name", "value"],
                "properties": {"name": {"type": "string"}, "value": {"type": "string"}},
            },
        },
        "sql": {"anyOf": [{"type": "string"}, {"type": "null"}]},
        "assumptions": {"type": "array", "items": {"type": "string"}},
        "message": {"anyOf": [{"type": "string"}, {"type": "null"}]},
    },
}


class TemplateParameter(BaseModel):
    name: str
    value: str


class QueryPlan(BaseModel):
    """What the model decided. Mirrors PLAN_JSON_SCHEMA."""

    status: Literal["query", "clarify", "unsupported"]
    template_name: str | None
    template_parameters: list[TemplateParameter]
    sql: str | None
    assumptions: list[str]
    message: str | None


class PlanError(Exception):
    """The plan cannot be executed. `feedback` is sent back to the model for one repair attempt."""

    def __init__(self, code: str, message: str, feedback: str, details: dict | None = None):
        super().__init__(message)
        self.code, self.message, self.feedback, self.details = code, message, feedback, details or {}


@dataclass
class ResolvedQuery:
    """A plan that passed validation: the exact SQL and bound arguments that will run."""

    sql: str
    arguments: dict | None
    template_name: str | None
    template_parameters: dict | None   # validated values, as strings, for reproducibility


RULES = """\
You translate questions about synthetic wearable health data into ONE read-only Spark SQL
query, or into one of the predefined analytical query_templates. You never run anything yourself.

Output: a JSON object with status, template_name, template_parameters, sql, assumptions, message.
- status "query": provide template_name with template_parameters (preferred), or sql (fallback).
- status "clarify": the question cannot be answered without more information (for example, no
  user is named for a per-user question). Put one short clarifying question in message.
- status "unsupported": the data cannot answer it (metrics that do not exist, predictions,
  anything that changes data), or it asks for medical interpretation, diagnosis or advice.
  Explain briefly in message. You may suggest a descriptive question the data can answer.

Choosing the query:
- Prefer a template whenever one answers the question. Templates already apply the analytical
  definitions correctly. Use raw SQL only for questions no template covers.
- Template parameters are strings: dates as YYYY-MM-DD, instants as ISO-8601 with a zone
  (e.g. 2026-10-22T08:00:00Z), users as user-0001.
- Raw SQL may only read the relations listed below, as a single SELECT. No DDL or DML.

Analytical definitions you must keep:
- Heart-rate averages are minute-bucketed: average readings within each minute_utc first,
  then across minutes. Never report a plain AVG(bpm) as "the average heart rate".
  Minute bucketing reduces but does not remove sampling bias: outside workouts readings are
  minutes apart, so most minutes have none and workouts stay over-represented. When reporting
  an average across activities, say it is a minute-bucketed estimate, not a time-weighted mean.
- Resting heart rate means template q1 (minute-bucketed mean of readings labelled rest).
- Missing is not zero. Never use COALESCE(..., 0) or treat absent days as zero steps. Use q2,
  which reports days without data as status no_data with steps NULL.
- Sleep questions use the sleep_sessions view or templates q3 and q4. A night (night_date) is
  the local date of the session start minus 12 hours.
- Coverage questions use template q6. Coverage is observed data, not device state.
- Dates are local dates (UTC + utc_offset_minutes). In raw SQL, always add the partition filter
  on the raw UTC timestamp: ts >= from - INTERVAL 14 HOURS AND ts < to + INTERVAL 36 HOURS,
  then filter local_date BETWEEN from AND to.

Time periods (state the dates you used in assumptions):
- "yesterday" = today - 1 day.
- "last 7 days" = today - 7 days through today - 1 day.
- "last week" = the previous calendar week, Monday through Sunday, before the current week.
- "the latest day" / "the most recent week of data" = relative to latest_data_date, not today.
- If a requested period has no data, still build the query: the result will show it.
"""

EXAMPLES = """\
Examples (today = 2026-10-27, latest_data_date = 2026-10-26):

Q: What was user-0003's resting heart rate last week?
A: {"status": "query", "template_name": "q1", "template_parameters": [{"name": "user", "value": "user-0003"},
    {"name": "from", "value": "2026-10-19"}, {"name": "to", "value": "2026-10-25"}], "sql": null,
    "assumptions": ["last week = Monday 2026-10-19 to Sunday 2026-10-25 (local dates)"], "message": null}

Q: What was the highest heart rate recorded during workouts yesterday, per user?
A: {"status": "query", "template_name": null, "template_parameters": [], "sql": "SELECT user_id, max(bpm) AS max_bpm
    FROM hr_readings WHERE activity_context = 'workout' AND event_time >= TIMESTAMP '2026-10-26 00:00:00' - INTERVAL 14 HOURS
    AND event_time < TIMESTAMP '2026-10-26 00:00:00' + INTERVAL 36 HOURS AND local_date = DATE '2026-10-26'
    GROUP BY user_id ORDER BY user_id", "assumptions": ["yesterday = 2026-10-26 (local date)"], "message": null}

Q: How was my sleep?
A: {"status": "clarify", "template_name": null, "template_parameters": [], "sql": null, "assumptions": [],
    "message": "Which user (for example user-0001) and which night do you mean?"}
"""


def build_system_prompt(schema: dict) -> str:
    """Rules + the /schema payload (conventions, relations, templates) + examples."""
    sections = [RULES, "Conventions of the analytical views:"]
    sections += [f"- {line}" for line in schema["conventions"]]

    sections.append("\nRelations you may query (namespace already selected, use the bare names):")
    for relation in schema["objects"]:
        sections.append(f"\n{relation['kind']} {relation['name']}: {relation['description'] or ''}")
        for column in relation["columns"]:
            sections.append(f"  {column['name']} {column['type']} - {column['description'] or ''}")

    sections.append("\nTemplates (prefer these):")
    for template in schema["templates"]:
        required = ", ".join(template["required"])
        optional = ", ".join(template["optional"]) or "none"
        sections.append(f"\n{template['name']} (required: {required}; optional: {optional})")
        sections += [f"  {line}" for line in template["description"]]

    sections.append("\n" + EXAMPLES)
    prompt = "\n".join(sections)
    if len(prompt) > SYSTEM_PROMPT_MAX_CHARS:
        raise ValueError(f"system prompt is {len(prompt)} characters, over {SYSTEM_PROMPT_MAX_CHARS}")
    return prompt


def build_user_message(question: str, today: date, latest_data_date: date | None, feedback: str | None = None) -> str:
    """The per-question part of the prompt, with the dates needed to resolve relative periods."""
    latest = latest_data_date.isoformat() if latest_data_date else "unknown"
    message = f"today = {today.isoformat()} (UTC)\nlatest_data_date = {latest}\n\nQuestion: {question}"
    if feedback:
        message += (f"\n\nYour previous answer could not be used: {feedback}\n"
                    "Return a corrected JSON plan, or status clarify/unsupported if it cannot be answered.")
    return message


def parse_plan(raw_output: str) -> QueryPlan:
    if len(raw_output) > RAW_OUTPUT_MAX_CHARS:
        raise PlanError("invalid_model_output", "model output is too long", "the output was too long")
    try:
        return QueryPlan.model_validate_json(raw_output)
    except ValidationError as error:
        first_problem = error.errors()[0]
        location = ".".join(str(part) for part in first_problem.get("loc", ())) or "output"
        reason = f"{location}: {first_problem.get('msg', 'invalid')}"
        raise PlanError("invalid_model_output", f"model output does not match the plan schema ({reason})",
                        f"it did not match the required JSON schema ({reason})") from None


def resolve_plan(plan: QueryPlan, namespace: str) -> ResolvedQuery:
    """Turn a status=query plan into validated SQL. Raises PlanError if it cannot be executed."""
    catalog, schema_name = namespace.split(".", 1)

    if plan.template_name:
        return _resolve_template(plan, namespace)

    if not plan.sql:
        raise PlanError("invalid_model_output", "plan has neither a template nor SQL",
                        "status was query but neither template_name nor sql was provided")
    try:
        sql_guard.validate(plan.sql, catalog=catalog, namespace=schema_name)
    except sql_guard.GuardError as error:
        raise PlanError("generated_sql_rejected", f"generated SQL was rejected: {error.message}",
                        f"the SQL was rejected by the validator: {error.message}",
                        {"guard_code": error.code, "sql": plan.sql}) from None
    return ResolvedQuery(sql=plan.sql, arguments=None, template_name=None, template_parameters=None)


def _resolve_template(plan: QueryPlan, namespace: str) -> ResolvedQuery:
    if plan.template_name not in query_templates.QUERIES:
        raise PlanError("invalid_template_parameters", f"unknown template {plan.template_name!r}",
                        f"template {plan.template_name!r} does not exist")
    raw_parameters = {parameter.name: parameter.value for parameter in plan.template_parameters}
    try:
        bound_parameters = query_templates.parse_params(plan.template_name, raw_parameters)
    except ValueError as error:
        raise PlanError("invalid_template_parameters", f"invalid template parameters: {error}",
                        f"the template parameters were invalid: {error}",
                        {"template": plan.template_name, "parameters": raw_parameters}) from None
    readable_parameters = {name: (None if value is None else str(value)) for name, value in bound_parameters.items()}
    return ResolvedQuery(sql=query_templates.sql_for(plan.template_name, namespace), arguments=bound_parameters,
                         template_name=plan.template_name, template_parameters=readable_parameters)


def describe_resolved_query(resolved: ResolvedQuery | None) -> dict | None:
    """The executed query in a reproducible form: template and bound parameters, or raw SQL."""
    if resolved is None:
        return None
    if resolved.template_name:
        return {"kind": "template", "template": resolved.template_name, "parameters": resolved.template_parameters}
    return {"kind": "sql", "sql": resolved.sql}

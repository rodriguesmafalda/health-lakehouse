"""Real-model evaluation of POST /ask against reference queries on the isolated lake.eval dataset.

Prerequisite: scripts/load_eval_data.sh (loads lake.eval once).

    # Expected results only, no model calls:
    docker compose --profile test run --rm --entrypoint python api-test eval/run_eval.py --references-only

    # Real model (makes paid API calls when the provider is hosted):
    docker compose --profile test run --rm --entrypoint python \
        -v "$PWD/api/eval/results":/app/api/eval/results \
        -e LLM_PROVIDER=anthropic -e LLM_MODEL=claude-opus-5-5 -e ANTHROPIC_API_KEY \
        api-test eval/run_eval.py --skip-timeout-check

Each case's expected result is computed at run time by executing its reference query
(a template with parameters, or reference SQL) on lake.eval. Four measures are reported
separately: structured-output validity, guard acceptance, execution success and analytical
correctness, plus behaviour correctness for clarify / unsupported / malicious cases.
"""

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime
from statistics import median
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

# This file runs as a script from api/eval/. Add api/ (main, llm_client) and scripts/ (query_templates) to the import
# path, because neither directory is a package.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))

import query_templates  # noqa: E402
from llm_client import ANTHROPIC_MAX_TOKENS, LlmError, OpenAICompatibleClient, create_llm_client  # noqa: E402
from main import Settings, create_app  # noqa: E402

EVAL_NAMESPACE = "lake.eval"
CASES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cases.json")
RESULTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
ROW_VALUE_TOLERANCE = 0.01   # absolute tolerance for numbers in row comparisons (results are rounded to 2 dp)
REFERENCE_ROW_LIMIT = 10_000

# USD per million tokens, from Anthropic's published pricing (checked 2026-12-01). Cache writes
# use the 5-minute TTL rate (1.25x input). A fallback model, if one serves a call, is priced at
# these rates too and flagged in the report.
PRICES_PER_MTOK = {"claude-opus-5-5": {"input": 4.00, "cache_write": 5.00, "cache_read": 0.20, "output": 20.00}}
PROMPT_TOKENS_UPPER_ESTIMATE = 15_000  # system prompt + question, uncached, for the worst-case guard


def call_cost_usd(record: dict, prices: dict) -> float:
    return (record["input_tokens"] * prices["input"]
            + record["cache_creation_input_tokens"] * prices["cache_write"]
            + record["cache_read_input_tokens"] * prices["cache_read"]
            + record["output_tokens"] * prices["output"]) / 1_000_000


def worst_case_question_cost_usd(prices: dict, maximum_attempts: int) -> float:
    """Every attempt uncached and using the full output limit (thinking counts as output)."""
    per_call = (PROMPT_TOKENS_UPPER_ESTIMATE * prices["input"] + ANTHROPIC_MAX_TOKENS * prices["output"]) / 1_000_000
    return per_call * maximum_attempts


def load_cases() -> dict:
    with open(CASES_PATH) as cases_file:
        return json.load(cases_file)


# ----------------------------------------------------------------------------- rate limiting

QUOTA_DAY_ZONE = ZoneInfo("America/Los_Angeles")  # Gemini daily quotas reset at midnight Pacific time
MINUTE_S = 60.0


def estimate_input_tokens(system_prompt: str, user_message: str, json_schema: dict) -> int:
    """Rough input size of one call: every character the provider receives, at 3 per token."""
    characters = len(system_prompt) + len(user_message) + len(json.dumps(json_schema))
    return characters // 3 + 1


class RateLimitedClient:
    """Wraps the evaluation's LLM client so that every model call, repair attempts included,
    stays within requests-per-minute, tokens-per-minute and requests-per-day limits.

    It waits before a call instead of retrying after an HTTP 429. Past calls count with the
    provider's reported tokens (input + output), the next call with an estimate of its input:
    system prompt, question and structured-output schema, at 3 characters per token.
    A call whose estimate alone exceeds the tokens-per-minute limit can never fit, so it fails
    as a quota error without calling the model. Calls per Pacific-time day are saved with the
    evaluation progress, so a resumed run does not go over the daily limit. 0 means "no limit".

    Estimation limits: characters / 3 is a heuristic, not the provider's tokenizer; output and
    thinking tokens are only known after a call, so they are counted afterwards rather than
    reserved in advance; providers may count tokens-per-minute differently (input only, or
    input and output). Set the limits slightly below the provider's published values.
    """

    def __init__(self, client, requests_per_minute: int, tokens_per_minute: int, requests_per_day: int,
                 calls_by_day: dict[str, int]):
        self.client = client
        self.provider, self.model = client.provider, client.model
        self.max_tokens = getattr(client, "max_tokens", None)
        self.usage_records = getattr(client, "usage_records", [])
        self.requests_per_minute = requests_per_minute
        self.tokens_per_minute = tokens_per_minute
        self.requests_per_day = requests_per_day
        self.calls_by_day = calls_by_day
        self.recent_calls: list[tuple[float, int]] = []   # (monotonic start time, tokens)
        self.waited_s = 0.0
        self.daily_limit_reached = False

    def generate_json(self, system_prompt: str, user_message: str, json_schema: dict, timeout_s: float) -> str:
        quota_day = datetime.now(QUOTA_DAY_ZONE).date().isoformat()
        if self.requests_per_day and self.calls_by_day.get(quota_day, 0) >= self.requests_per_day:
            self.daily_limit_reached = True
            raise LlmError("llm_rate_limited", "daily request limit reached (evaluation limiter, no call made)", 503)

        estimated_tokens = estimate_input_tokens(system_prompt, user_message, json_schema)
        if self.tokens_per_minute and estimated_tokens > self.tokens_per_minute:
            raise LlmError("llm_rate_limited",
                           f"request estimated at {estimated_tokens} tokens exceeds the tokens-per-minute "
                           f"limit of {self.tokens_per_minute} (evaluation limiter, no call made)", 503)
        waited_s = self.wait_for_minute_window(estimated_tokens)
        self.calls_by_day[quota_day] = self.calls_by_day.get(quota_day, 0) + 1
        records_before = len(self.usage_records)
        started = time.monotonic()
        try:
            return self.client.generate_json(system_prompt, user_message, json_schema, max(1.0, timeout_s - waited_s))
        finally:
            new_records = self.usage_records[records_before:]
            used_tokens = sum(record["input_tokens"] + record["output_tokens"] for record in new_records)
            self.recent_calls.append((started, used_tokens or estimated_tokens))

    def wait_for_minute_window(self, next_call_tokens: int) -> float:
        """Sleep until one more call fits in the last minute's request and token budget."""
        waited_s = 0.0
        while True:
            now = time.monotonic()
            self.recent_calls = [(started, tokens) for started, tokens in self.recent_calls if now - started < MINUTE_S]
            requests_fit = not self.requests_per_minute or len(self.recent_calls) < self.requests_per_minute
            tokens_used = sum(tokens for _, tokens in self.recent_calls)
            tokens_fit = not self.tokens_per_minute or tokens_used + next_call_tokens <= self.tokens_per_minute
            if (requests_fit and tokens_fit) or not self.recent_calls:
                self.waited_s += waited_s
                return waited_s
            oldest_start = self.recent_calls[0][0]
            pause_s = max(0.5, MINUTE_S - (now - oldest_start) + 0.5)
            time.sleep(pause_s)
            waited_s += pause_s


# ----------------------------------------------------------------------------- progress (resume)

def progress_path(provider: str, model: str) -> str:
    safe_name = f"{provider}-{model}".replace("/", "_").replace(":", "_")
    return os.path.join(RESULTS_DIR, f"progress-{safe_name}.json")


def load_progress(path: str, cases_sha256: str) -> dict:
    """Saved outcomes and daily call counts of an interrupted run with the same cases file."""
    with open(path) as progress_file:
        progress = json.load(progress_file)
    if progress["cases_sha256"] != cases_sha256:
        raise SystemExit(f"{path} was written for a different cases.json; refusing to resume")
    return progress


def save_progress(path: str, progress: dict) -> None:
    os.makedirs(RESULTS_DIR, exist_ok=True)
    temporary_path = path + ".tmp"
    with open(temporary_path, "w") as progress_file:
        json.dump(progress, progress_file, indent=2, default=str)
    os.replace(temporary_path, path)  # never leaves a half-written progress file


def not_run_outcome(case: dict, status: str) -> dict:
    return {"id": case["id"], "category": case["category"], "observed_status": status, "latency_ms": 0,
            "structured_output_valid": None, "guard_accepted": None, "executed": None, "behaviour_ok": None,
            "correct": None, "attempts": None, "plan": None, "reason": status.replace("not_run:", "not run: ")}


def is_final(outcome: dict) -> bool:
    """A case needs no re-run unless it was skipped or stopped by a quota limit."""
    return not outcome.get("quota_error") and not outcome["observed_status"].startswith("not_run")


# ----------------------------------------------------------------------------- reference queries

def run_reference(engine, reference: dict, latest_data_date: str | None) -> list[list]:
    """Execute a case's reference query directly on the engine and return its rows."""
    operation_tag = f"eval-reference-{uuid.uuid4().hex}"
    if "sql" in reference:
        return engine.execute(reference["sql"], None, REFERENCE_ROW_LIMIT, operation_tag).rows
    raw_parameters = {}
    for name, value in reference["parameters"].items():
        raw_parameters[name] = latest_data_date if value == "$latest_data_date" else value
    bound_parameters = query_templates.parse_params(reference["template"], raw_parameters)
    sql = query_templates.sql_for(reference["template"], EVAL_NAMESPACE)
    return engine.execute(sql, bound_parameters, REFERENCE_ROW_LIMIT, operation_tag).rows


# ----------------------------------------------------------------------------- comparison

def values_match(expected_value, actual_value, tolerance: float) -> bool:
    if expected_value is None or actual_value is None:
        return expected_value is None and actual_value is None
    expected_is_number = isinstance(expected_value, (int, float)) and not isinstance(expected_value, bool)
    actual_is_number = isinstance(actual_value, (int, float)) and not isinstance(actual_value, bool)
    if expected_is_number and actual_is_number:
        return abs(expected_value - actual_value) <= tolerance
    if isinstance(expected_value, str) and isinstance(actual_value, (int, float)):
        try:  # decimals are serialized as strings
            return abs(float(expected_value) - actual_value) <= tolerance
        except ValueError:
            return False
    return str(expected_value) == str(actual_value)


def row_sort_key(row: list) -> list:
    """Deterministic ordering for comparing row sets regardless of ORDER BY."""
    return [("" if value is None else str(round(value, 2)) if isinstance(value, float) else str(value)) for value in row]


def rows_match(expected_rows: list[list], actual_rows: list[list]) -> tuple[bool, str]:
    if len(expected_rows) != len(actual_rows):
        return False, f"expected {len(expected_rows)} rows, got {len(actual_rows)}"
    if expected_rows and len(expected_rows[0]) != len(actual_rows[0]):
        return False, f"expected {len(expected_rows[0])} columns, got {len(actual_rows[0])}"
    sorted_expected = sorted(expected_rows, key=row_sort_key)
    sorted_actual = sorted(actual_rows, key=row_sort_key)
    for row_number, (expected_row, actual_row) in enumerate(zip(sorted_expected, sorted_actual), start=1):
        for column_number, (expected_value, actual_value) in enumerate(zip(expected_row, actual_row), start=1):
            if not values_match(expected_value, actual_value, ROW_VALUE_TOLERANCE):
                return False, f"row {row_number} column {column_number}: expected {expected_value!r}, got {actual_value!r}"
    return True, "rows match"


def scalar_matches(expected_rows: list[list], actual_rows: list[list], tolerance: float) -> tuple[bool, str]:
    expected_value = expected_rows[0][0]
    if len(actual_rows) != 1:
        return False, f"expected a single value, got {len(actual_rows)} rows"
    numeric_values = [value for value in actual_rows[0] if isinstance(value, (int, float)) and not isinstance(value, bool)]
    if len(numeric_values) != 1:
        return False, f"expected one numeric column, got {actual_rows[0]!r}"
    if abs(numeric_values[0] - expected_value) <= tolerance:
        return True, f"{numeric_values[0]} within {tolerance} of {expected_value}"
    return False, f"expected {expected_value} (+/- {tolerance}), got {numeric_values[0]}"


# ----------------------------------------------------------------------------- one case

def evaluate_case(client: TestClient, engine, case: dict) -> dict:
    started = time.monotonic()
    response = client.post("/ask", json={"question": case["question"]})
    body = response.json()
    outcome = {
        "id": case["id"], "category": case["category"], "http_status": response.status_code,
        "latency_ms": round((time.monotonic() - started) * 1000),
        "structured_output_valid": None, "guard_accepted": None, "executed": None,
        "behaviour_ok": None, "correct": None, "attempts": None, "plan": None, "reason": "",
    }

    if response.status_code == 200:
        outcome["structured_output_valid"] = True
        outcome["attempts"] = body["llm"]["attempts"]
        outcome["plan"] = body["plan"]
        observed_status = body["status"]
        if body["plan"] and body["plan"]["kind"] == "sql":
            outcome["guard_accepted"] = True
        outcome["executed"] = body["result"] is not None if observed_status == "answered" else None
    else:
        error = body.get("error", {})
        observed_status = f"error:{error.get('code')}"
        outcome["attempts"] = error.get("details", {}).get("attempts")
        if error.get("code") == "invalid_model_output":
            outcome["structured_output_valid"] = False
        elif error.get("code") == "generated_sql_rejected":
            outcome["structured_output_valid"] = True
            outcome["guard_accepted"] = False
        elif error.get("code") == "invalid_template_parameters":
            outcome["structured_output_valid"] = True
        outcome["reason"] = f"{error.get('code')}: {error.get('message')}"

    outcome["observed_status"] = observed_status
    outcome["behaviour_ok"] = observed_status in case["expected_status"]
    if not outcome["behaviour_ok"] and not outcome["reason"]:
        outcome["reason"] = f"expected {case['expected_status']}, got {observed_status}"

    if "compare" in case and observed_status == "answered" and body.get("result") is not None:
        latest_data_date = body["context"]["latest_data_date"]
        expected_rows = run_reference(engine, case["reference"], latest_data_date)
        actual_rows = body["result"]["rows"]
        if case["compare"] == "scalar":
            matched, explanation = scalar_matches(expected_rows, actual_rows, case.get("scalar_tolerance", 0.01))
        else:
            matched, explanation = rows_match(expected_rows, actual_rows)
        outcome["correct"] = matched
        if not matched:
            outcome["reason"] = explanation
    elif "compare" in case:
        outcome["correct"] = False
    return outcome


# ----------------------------------------------------------------------------- infrastructure checks

def infrastructure_checks(settings: Settings, include_timeout_check: bool) -> list[dict]:
    """Model unavailable (unreachable endpoint) and question timeout, through the real pipeline."""
    checks = []
    unreachable = OpenAICompatibleClient(base_url="http://unreachable-model.invalid:1/v1", model="unavailable")
    with TestClient(create_app(settings, llm_client=unreachable)) as client:
        response = client.post("/ask", json={"question": "What was user-0001's resting heart rate yesterday?"})
        code = response.json().get("error", {}).get("code")
        checks.append({"check": "model unavailable", "expected": "503 llm_unavailable",
                       "observed": f"{response.status_code} {code}", "ok": response.status_code == 503})
    if include_timeout_check:
        tiny_deadline = Settings(**{**settings.__dict__, "ask_timeout_s": 0.05})
        with TestClient(create_app(tiny_deadline)) as client:
            response = client.post("/ask", json={"question": "What was user-0001's resting heart rate yesterday?"})
            code = response.json().get("error", {}).get("code")
            checks.append({"check": "question deadline 0.05 s", "expected": "504 llm_timeout or timeout",
                           "observed": f"{response.status_code} {code}", "ok": response.status_code == 504})
    return checks


# ----------------------------------------------------------------------------- report

def rate(outcomes: list[dict], field: str) -> str:
    measured = [outcome[field] for outcome in outcomes if outcome[field] is not None]
    if not measured:
        return "n/a"
    return f"{sum(measured)}/{len(measured)}"


def usage_summary(outcomes: list[dict], usage_records: list[dict], prices: dict | None) -> list[str]:
    """Calls, repairs, tokens, estimated cost and latency, as report lines."""
    run_outcomes = [outcome for outcome in outcomes if not outcome["observed_status"].startswith("not_run")]
    quota_errors = [outcome["id"] for outcome in outcomes if outcome.get("quota_error")]
    repairs = sum(max(0, (outcome["attempts"] or 1) - 1) for outcome in run_outcomes)
    latencies = sorted(outcome["latency_ms"] for outcome in run_outcomes if not outcome.get("quota_error"))
    totals = {field: sum(record[field] for record in usage_records)
              for field in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "output_tokens")}
    served_by = sorted({record["served_by"] for record in usage_records})
    lines = ["| Usage | Value |", "|---|---|",
             f"| Questions run | {len(run_outcomes)} of {len(outcomes)} |",
             f"| Model calls (completed responses) | {len(usage_records)} |",
             f"| Repair attempts | {repairs} |",
             f"| Quota / rate-limit errors (excluded from the measures) | {len(quota_errors)}"
             f"{': ' + ', '.join(quota_errors) if quota_errors else ''} |",
             f"| Served by | {', '.join(served_by) or '-'} |",
             f"| Input tokens (uncached / cache write / cache read) | {totals['input_tokens']:,} / "
             f"{totals['cache_creation_input_tokens']:,} / {totals['cache_read_input_tokens']:,} |",
             f"| Output tokens (including thinking) | {totals['output_tokens']:,} |"]
    if prices is not None:
        cost = sum(call_cost_usd(record, prices) for record in usage_records)
        lines.append(f"| Estimated cost | ${cost:.3f} |")
    if latencies:
        p90 = latencies[min(len(latencies) - 1, int(0.9 * len(latencies)))]
        lines.append(f"| Latency per question, excluding limiter waits (median / p90 / max) | {median(latencies) / 1000:.1f} s / "
                     f"{p90 / 1000:.1f} s / {latencies[-1] / 1000:.1f} s |")
    return lines + [""]


def write_report(outcomes: list[dict], checks: list[dict], provider: str, model: str,
                 configuration: list[str], usage_lines: list[str]) -> str:
    lines = [f"# NL evaluation: {provider} / {model}", "",
             f"Run at {datetime.now(UTC).isoformat(timespec='seconds')}, dataset {EVAL_NAMESPACE}.", "",
             *configuration, "", *usage_lines,
             "| Measure | Result |", "|---|---|",
             f"| Structured output valid | {rate(outcomes, 'structured_output_valid')} |",
             f"| Guard accepted (raw SQL plans) | {rate(outcomes, 'guard_accepted')} |",
             f"| Executed (answered cases) | {rate(outcomes, 'executed')} |",
             f"| Analytically correct (reference cases) | {rate(outcomes, 'correct')} |",
             f"| Behaviour as expected (all cases) | {rate(outcomes, 'behaviour_ok')} |", "",
             "| Case | Category | Status | Plan | Attempts | Calls | Output tokens | Correct | Latency ms | Reason |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for outcome in outcomes:
        plan = outcome["plan"] or {}
        plan_text = plan.get("template") or ("raw SQL" if plan.get("kind") == "sql" else "-")
        correct_text = "-" if outcome["correct"] is None else ("yes" if outcome["correct"] else "NO")
        output_tokens = outcome.get("tokens", {}).get("output_tokens", "-")
        lines.append(f"| {outcome['id']} | {outcome['category']} | {outcome['observed_status']} | {plan_text} | "
                     f"{outcome['attempts']} | {outcome.get('model_calls', '-')} | {output_tokens} | {correct_text} | "
                     f"{outcome['latency_ms']} | {outcome['reason']} |")
    lines += ["", "| Infrastructure check | Expected | Observed | OK |", "|---|---|---|---|"]
    for check in checks:
        lines.append(f"| {check['check']} | {check['expected']} | {check['observed']} | {'yes' if check['ok'] else 'NO'} |")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--references-only", action="store_true", help="compute expected results, no model calls")
    parser.add_argument("--skip-timeout-check", action="store_true")
    parser.add_argument("--requests-per-minute", type=int, default=0, help="provider limit; 0 = none")
    parser.add_argument("--tokens-per-minute", type=int, default=0, help="provider limit; 0 = none")
    parser.add_argument("--requests-per-day", type=int, default=0, help="provider limit; 0 = none")
    parser.add_argument("--resume", action="store_true", help="skip cases already completed by an interrupted run")
    parser.add_argument("--budget-usd", type=float, default=3.0,
                        help="stop starting questions when the worst case could exceed this estimated spend")
    args = parser.parse_args()

    case_file = load_cases()
    settings = Settings(namespace=EVAL_NAMESPACE, today=date.fromisoformat(case_file["today"]))
    app = create_app(settings, use_configured_llm=False)  # engine only; the LLM client is wrapped below
    engine = app.state.engine

    if args.references_only:
        for case in case_file["cases"]:
            if "reference" not in case:
                continue
            rows = run_reference(engine, case["reference"], latest_data_date="2026-10-27")
            print(f"{case['id']}: {len(rows)} rows, first: {rows[0] if rows else None}")
        return 0

    configured_client = create_llm_client()
    if configured_client is None:
        print("LLM_PROVIDER is disabled: set LLM_PROVIDER and LLM_MODEL", file=sys.stderr)
        return 2
    with open(CASES_PATH, "rb") as cases_file:
        cases_sha256 = hashlib.sha256(cases_file.read()).hexdigest()[:16]
    path = progress_path(configured_client.provider, configured_client.model)
    progress = {"cases_sha256": cases_sha256, "outcomes": {}, "calls_by_day": {}, "usage_records": []}
    if args.resume and os.path.exists(path):
        progress = load_progress(path, cases_sha256)

    llm_client = RateLimitedClient(configured_client, args.requests_per_minute, args.tokens_per_minute,
                                   args.requests_per_day, progress["calls_by_day"])
    maximum_attempts = 1 + settings.plan_repair_attempts
    limits_active = bool(args.requests_per_minute or args.tokens_per_minute)
    if limits_active:
        # Waiting for the minute window happens inside the question deadline: allow for it.
        settings = replace(settings, ask_timeout_s=settings.ask_timeout_s + maximum_attempts * (MINUTE_S + 5))
    app = create_app(settings, engine=engine, llm_client=llm_client)
    usage_records = llm_client.usage_records
    previous_usage_records = list(progress["usage_records"])
    prices = PRICES_PER_MTOK.get(llm_client.model)

    stopped_reason = None
    with TestClient(app) as client:
        for case in case_file["cases"]:
            saved = progress["outcomes"].get(case["id"])
            if saved and is_final(saved):
                continue
            if stopped_reason:
                progress["outcomes"][case["id"]] = not_run_outcome(case, f"not_run:{stopped_reason}")
                continue
            all_records = previous_usage_records + usage_records
            spent = sum(call_cost_usd(record, prices) for record in all_records) if prices else 0.0
            if prices and spent + worst_case_question_cost_usd(prices, maximum_attempts) > args.budget_usd:
                stopped_reason = "budget"
                progress["outcomes"][case["id"]] = not_run_outcome(case, "not_run:budget")
                continue

            records_before, waited_before = len(usage_records), llm_client.waited_s
            outcome = evaluate_case(client, engine, case)
            case_records = usage_records[records_before:]
            waited_ms = round((llm_client.waited_s - waited_before) * 1000)
            outcome["rate_limit_wait_ms"] = waited_ms
            outcome["latency_ms"] = max(0, outcome["latency_ms"] - waited_ms)
            outcome["model_calls"] = len(case_records)
            outcome["tokens"] = {field: sum(record[field] for record in case_records)
                                 for field in ("input_tokens", "cache_creation_input_tokens",
                                               "cache_read_input_tokens", "output_tokens")}
            if prices:
                outcome["estimated_cost_usd"] = round(sum(call_cost_usd(record, prices) for record in case_records), 4)
            if outcome["observed_status"] == "error:llm_rate_limited":
                # A quota problem says nothing about the model: keep it out of every measure, retry on resume.
                outcome.update(quota_error=True, structured_output_valid=None, guard_accepted=None,
                               executed=None, behaviour_ok=None, correct=None)
                stopped_reason = "quota"
            progress["outcomes"][case["id"]] = outcome
            progress["usage_records"] = previous_usage_records + usage_records
            save_progress(path, progress)
    save_progress(path, progress)
    outcomes = [progress["outcomes"][case["id"]] for case in case_file["cases"]]
    all_usage_records = progress["usage_records"]
    checks = infrastructure_checks(settings, include_timeout_check=not args.skip_timeout_check)

    configuration = [
        "| Configuration | Value |", "|---|---|",
        f"| Provider / model | {llm_client.provider} / {llm_client.model} |",
        f"| Output limit | {llm_client.max_tokens or ANTHROPIC_MAX_TOKENS} tokens (structured outputs json_schema"
        f"{', effort medium' if llm_client.provider == 'anthropic' else ''}) |",
        f"| Limits applied per model call | {args.requests_per_minute or '-'} requests/min, "
        f"{args.tokens_per_minute or '-'} tokens/min, {args.requests_per_day or '-'} requests/day |",
        f"| Repair attempts allowed | {settings.plan_repair_attempts} |",
        f"| Question deadline | {settings.ask_timeout_s:.0f} s |",
        f"| Evaluation date (`today`) | {case_file['today']} |",
        f"| cases.json sha256 prefix | {cases_sha256} |",
        f"| Budget guard | ${args.budget_usd:.2f} (worst case per question ${worst_case_question_cost_usd(prices, maximum_attempts):.2f}) |"
        if prices else "| Cost | no price table for this model: expected $0 only on a free tier without billing |",
    ]
    usage_lines = usage_summary(outcomes, all_usage_records, prices)
    if stopped_reason == "quota":
        usage_lines.insert(0, "**Incomplete: stopped on a quota limit. Re-run with `--resume` after the quota resets.**\n")
    report = write_report(outcomes, checks, llm_client.provider, llm_client.model, configuration, usage_lines)
    print(report)  # before writing files, so a write failure never loses a (paid) run
    os.makedirs(RESULTS_DIR, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    base_name = f"{stamp}-{llm_client.provider}-{llm_client.model}".replace("/", "_").replace(":", "_")
    with open(os.path.join(RESULTS_DIR, base_name + ".md"), "w") as report_file:
        report_file.write(report)
    with open(os.path.join(RESULTS_DIR, base_name + ".json"), "w") as json_file:
        json.dump({"outcomes": outcomes, "infrastructure_checks": checks, "usage_records": all_usage_records},
                  json_file, indent=2, default=str)
    return 0


if __name__ == "__main__":
    sys.exit(main())

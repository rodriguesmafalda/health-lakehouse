"""Real-model evaluation of POST /ask against reference queries on the isolated lake.eval dataset.

Prerequisite: scripts/load_eval_data.sh (loads lake.eval once).

    # Expected results only, no model calls:
    docker compose --profile test run --rm --entrypoint python api-test eval/run_eval.py --references-only

    # Real model (makes paid API calls when the provider is hosted):
    docker compose --profile test run --rm --entrypoint python \
        -e LLM_PROVIDER=anthropic -e LLM_MODEL=claude-opus-5-5 -e ANTHROPIC_API_KEY \
        api-test eval/run_eval.py

Each case's expected result is computed at run time by executing its reference query
(a template with parameters, or reference SQL) on lake.eval. Four measures are reported
separately: structured-output validity, guard acceptance, execution success and analytical
correctness, plus behaviour correctness for clarify / unsupported / malicious cases.
"""

import argparse
import json
import os
import sys
import time
import uuid
from datetime import UTC, date, datetime

from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))

import query as templates  # noqa: E402
from llm import OpenAICompatibleClient  # noqa: E402
from main import Settings, create_app  # noqa: E402

EVAL_NAMESPACE = "lake.eval"
CASES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cases.json")
RESULTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
ROW_VALUE_TOLERANCE = 0.01   # absolute tolerance for numbers in row comparisons (results are rounded to 2 dp)
REFERENCE_ROW_LIMIT = 10_000


def load_cases() -> dict:
    with open(CASES_PATH) as cases_file:
        return json.load(cases_file)


# ----------------------------------------------------------------------------- reference queries

def run_reference(engine, reference: dict, latest_data_date: str | None) -> list[list]:
    """Execute a case's reference query directly on the engine and return its rows."""
    operation_tag = f"eval-reference-{uuid.uuid4().hex}"
    if "sql" in reference:
        return engine.execute(reference["sql"], None, REFERENCE_ROW_LIMIT, operation_tag).rows
    raw_parameters = {}
    for name, value in reference["parameters"].items():
        raw_parameters[name] = latest_data_date if value == "$latest_data_date" else value
    bound_parameters = templates.parse_params(reference["template"], raw_parameters)
    sql = templates.sql_for(reference["template"], EVAL_NAMESPACE)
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


def write_report(outcomes: list[dict], checks: list[dict], provider: str, model: str) -> str:
    lines = [f"# NL evaluation: {provider} / {model}", "",
             f"Run at {datetime.now(UTC).isoformat(timespec='seconds')}, dataset {EVAL_NAMESPACE}.", "",
             "| Measure | Result |", "|---|---|",
             f"| Structured output valid | {rate(outcomes, 'structured_output_valid')} |",
             f"| Guard accepted (raw SQL plans) | {rate(outcomes, 'guard_accepted')} |",
             f"| Executed (answered cases) | {rate(outcomes, 'executed')} |",
             f"| Analytically correct (reference cases) | {rate(outcomes, 'correct')} |",
             f"| Behaviour as expected (all cases) | {rate(outcomes, 'behaviour_ok')} |", "",
             "| Case | Category | Status | Plan | Attempts | Correct | Latency ms | Reason |",
             "|---|---|---|---|---|---|---|---|"]
    for outcome in outcomes:
        plan = outcome["plan"] or {}
        plan_text = plan.get("template") or ("raw SQL" if plan.get("kind") == "sql" else "-")
        correct_text = "-" if outcome["correct"] is None else ("yes" if outcome["correct"] else "NO")
        lines.append(f"| {outcome['id']} | {outcome['category']} | {outcome['observed_status']} | {plan_text} | "
                     f"{outcome['attempts']} | {correct_text} | {outcome['latency_ms']} | {outcome['reason']} |")
    lines += ["", "| Infrastructure check | Expected | Observed | OK |", "|---|---|---|---|"]
    for check in checks:
        lines.append(f"| {check['check']} | {check['expected']} | {check['observed']} | {'yes' if check['ok'] else 'NO'} |")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--references-only", action="store_true", help="compute expected results, no model calls")
    parser.add_argument("--skip-timeout-check", action="store_true")
    args = parser.parse_args()

    case_file = load_cases()
    settings = Settings(namespace=EVAL_NAMESPACE, today=date.fromisoformat(case_file["today"]))
    app = create_app(settings, use_configured_llm=not args.references_only)
    engine = app.state.engine

    if args.references_only:
        for case in case_file["cases"]:
            if "reference" not in case:
                continue
            rows = run_reference(engine, case["reference"], latest_data_date="2026-10-27")
            print(f"{case['id']}: {len(rows)} rows, first: {rows[0] if rows else None}")
        return 0

    llm_client = app.state.llm_client
    if llm_client is None:
        print("LLM_PROVIDER is disabled: set LLM_PROVIDER and LLM_MODEL", file=sys.stderr)
        return 2
    with TestClient(app) as client:
        outcomes = [evaluate_case(client, engine, case) for case in case_file["cases"]]
    checks = infrastructure_checks(settings, include_timeout_check=not args.skip_timeout_check)

    report = write_report(outcomes, checks, llm_client.provider, llm_client.model)
    os.makedirs(RESULTS_DIR, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    base_name = f"{stamp}-{llm_client.provider}-{llm_client.model}".replace("/", "_").replace(":", "_")
    with open(os.path.join(RESULTS_DIR, base_name + ".md"), "w") as report_file:
        report_file.write(report)
    with open(os.path.join(RESULTS_DIR, base_name + ".json"), "w") as json_file:
        json.dump({"outcomes": outcomes, "infrastructure_checks": checks}, json_file, indent=2, default=str)
    print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""HTTP query API: validated read-only SQL and parameterized analytical templates over Spark Connect.

A trusted local demonstration over synthetic data, not a production security boundary
(no authentication, and SQL validation is a narrowing filter, not isolation).
"""

import asyncio
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass, field

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

import guard
from engine import Engine, EngineError

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
import query as templates  # noqa: E402  - the same template files and parameter validation as the CLI

SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql")
VIEWS = ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions")
TABLES = ("heart_rate", "steps", "sleep_stages")
log = logging.getLogger("api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


@dataclass
class Settings:
    remote: str = os.environ.get("SPARK_REMOTE", "sc://spark-connect:15002")
    namespace: str = os.environ.get("API_NAMESPACE", "lake.health")
    default_rows: int = int(os.environ.get("API_DEFAULT_ROWS", "1000"))
    max_rows: int = int(os.environ.get("API_MAX_ROWS", "10000"))
    timeout_s: float = float(os.environ.get("API_QUERY_TIMEOUT_S", "30"))
    max_timeout_s: float = float(os.environ.get("API_MAX_TIMEOUT_S", "120"))
    max_concurrent: int = int(os.environ.get("API_MAX_CONCURRENT", "2"))
    cancel_grace_s: float = float(os.environ.get("API_CANCEL_GRACE_S", "10"))
    health_timeout_s: float = 5.0
    extra: dict = field(default_factory=dict)


class ApiError(Exception):
    def __init__(self, code: str, message: str, status: int, details: dict | None = None):
        super().__init__(message)
        self.code, self.message, self.status, self.details = code, message, status, details or {}


class QueryRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=guard.MAX_SQL_CHARS)
    max_rows: int | None = Field(default=None, ge=1)
    timeout_s: float | None = Field(default=None, gt=0)


class TemplateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=32)
    params: dict[str, str | int | None] = Field(default_factory=dict)
    max_rows: int | None = Field(default=None, ge=1)
    timeout_s: float | None = Field(default=None, gt=0)


def error_body(code: str, message: str, details=None) -> dict:
    return {"error": {"code": code, "message": message, "details": details or {}}}


def _leading_comments(path: str) -> list[str]:
    lines = []
    with open(path) as f:
        for line in f:
            if not line.startswith("--"):
                if lines:
                    break
                continue
            text = line[2:].strip()
            if text:
                lines.append(text)
    return lines


def create_app(settings: Settings | None = None, engine: Engine | None = None) -> FastAPI:
    settings = settings or Settings()
    engine = engine or Engine(settings.remote, settings.namespace)
    catalog, namespace = settings.namespace.split(".", 1)
    app = FastAPI(title="Health lakehouse query API", version="1")
    app.state.settings, app.state.engine, app.state.schema = settings, engine, None
    semaphore = asyncio.Semaphore(settings.max_concurrent)

    # ------------------------------------------------------------------ errors

    @app.exception_handler(ApiError)
    async def api_error(_: Request, exc: ApiError):
        return JSONResponse(error_body(exc.code, exc.message, exc.details), status_code=exc.status)

    @app.exception_handler(guard.GuardError)
    async def guard_error(_: Request, exc: guard.GuardError):
        return JSONResponse(error_body(exc.code, exc.message), status_code=exc.status)

    @app.exception_handler(EngineError)
    async def engine_error(_: Request, exc: EngineError):
        return JSONResponse(error_body(exc.code, exc.message), status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, exc: RequestValidationError):
        details = [{"field": ".".join(str(p) for p in e.get("loc", ())), "message": e.get("msg", "")}
                   for e in exc.errors()]  # no input values echoed back
        return JSONResponse(error_body("invalid_request", "request body is invalid", {"errors": details}), status_code=400)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_: Request, exc: StarletteHTTPException):
        code = {404: "not_found", 405: "method_not_allowed"}.get(exc.status_code, "http_error")
        return JSONResponse(error_body(code, str(exc.detail)), status_code=exc.status_code)

    @app.exception_handler(Exception)
    async def unexpected(_: Request, exc: Exception):
        log.exception("unexpected error")  # details stay in the server log
        return JSONResponse(error_body("internal_error", "internal error"), status_code=500)

    # ------------------------------------------------------------------ execution

    def limits(max_rows, timeout_s):
        rows = max_rows or settings.default_rows
        if rows > settings.max_rows:
            raise ApiError("invalid_request", f"max_rows must be <= {settings.max_rows}", 400)
        timeout = timeout_s or settings.timeout_s
        if timeout > settings.max_timeout_s:
            raise ApiError("invalid_request", f"timeout_s must be <= {settings.max_timeout_s}", 400)
        return rows, timeout

    async def run_bounded(sql: str, args: dict | None, max_rows: int, timeout_s: float) -> dict:
        if semaphore.locked():
            raise ApiError("too_many_concurrent_queries", f"at most {settings.max_concurrent} concurrent queries", 429)
        if not await asyncio.to_thread(engine.reachable):
            engine.reset()  # a restarted server will not know the old session
            raise ApiError("engine_unavailable", "query engine is not reachable", 503)
        await semaphore.acquire()
        tag = f"api-{uuid.uuid4().hex}"
        started = time.monotonic()
        deadline = started + timeout_s  # also bounds the engine's single reconnect retry
        task = asyncio.ensure_future(asyncio.to_thread(engine.execute, sql, args, max_rows, tag, deadline))
        # The slot is released only when the worker thread returns, never on timeout alone.
        task.add_done_callback(lambda t: (semaphore.release(), t.cancelled() or t.exception()))
        try:
            result = await asyncio.wait_for(asyncio.shield(task), timeout_s)
        except asyncio.TimeoutError:
            interrupted = await asyncio.wait_for(asyncio.to_thread(engine.interrupt, tag), settings.cancel_grace_s)
            try:
                await asyncio.wait_for(asyncio.shield(task), settings.cancel_grace_s)
                finished = True
            except asyncio.TimeoutError:
                finished = False
            except Exception:  # noqa: BLE001 - the expected outcome is a cancellation error
                finished = True
            raise ApiError("timeout", f"query exceeded {timeout_s} s", 504, {
                "request_id": tag, "cancel_requested": True, "operations_interrupted": len(interrupted),
                "worker_finished": finished}) from None
        return {"columns": result.columns, "rows": result.rows, "row_count": len(result.rows),
                "truncated": result.truncated, "max_rows": max_rows,
                "duration_ms": round((time.monotonic() - started) * 1000), "request_id": tag}

    # ------------------------------------------------------------------ routes

    @app.get("/health")
    async def health():
        if not await asyncio.to_thread(engine.reachable):
            raise ApiError("engine_unavailable", "query engine is not reachable", 503)
        try:
            version = await asyncio.wait_for(asyncio.to_thread(engine.version), settings.health_timeout_s)
        except asyncio.TimeoutError:
            raise ApiError("engine_unavailable", "query engine did not respond", 503) from None
        return {"status": "ok", "engine": "spark-connect", "spark_version": version, "namespace": settings.namespace}

    @app.get("/schema")
    async def schema():
        if app.state.schema is None:
            app.state.schema = await asyncio.wait_for(asyncio.to_thread(build_schema), settings.timeout_s)
        return app.state.schema

    def build_schema() -> dict:
        spark = engine.session()
        objects = []
        for kind, names in (("view", VIEWS), ("table", TABLES)):
            for name in names:
                rows = spark.sql(f"DESCRIBE TABLE EXTENDED {settings.namespace}.{name}").collect()
                columns, description, in_columns = [], None, True
                for r in rows:
                    if not r.col_name or r.col_name.startswith("#"):
                        in_columns = False
                        continue
                    if in_columns:
                        columns.append({"name": r.col_name, "type": r.data_type, "description": r.comment})
                    elif r.col_name == "Comment":
                        description = r.data_type
                objects.append({"name": name, "kind": kind, "description": description, "columns": columns})
        return {
            "namespace": settings.namespace,
            "conventions": _leading_comments(os.path.join(SQL_DIR, "views.sql")),
            "objects": objects,
            "templates": [{"name": n, "file": f, "required": list(req), "optional": list(opt),
                           "description": _leading_comments(os.path.join(SQL_DIR, "queries", f))}
                          for n, (f, req, opt) in templates.QUERIES.items()],
            "limits": {"default_rows": settings.default_rows, "max_rows": settings.max_rows,
                       "timeout_s": settings.timeout_s, "max_concurrent": settings.max_concurrent,
                       "max_sql_chars": guard.MAX_SQL_CHARS,
                       "note": "LIMIT and max_rows cap returned rows, not data scanned."},
        }

    @app.post("/query")
    async def run_query(body: QueryRequest):
        guard.validate(body.sql, catalog=catalog, namespace=namespace)
        rows, timeout = limits(body.max_rows, body.timeout_s)
        return await run_bounded(body.sql, None, rows, timeout)

    @app.post("/query/template")
    async def run_template(body: TemplateRequest):
        if body.name not in templates.QUERIES:
            raise ApiError("unknown_template", f"unknown template {body.name!r}", 404,
                           {"available": sorted(templates.QUERIES)})
        try:
            params = templates.parse_params(body.name, {k: str(v) for k, v in body.params.items() if v is not None})
        except ValueError as exc:
            raise ApiError("invalid_parameters", str(exc), 400) from None
        rows, timeout = limits(body.max_rows, body.timeout_s)
        result = await run_bounded(templates.sql_for(body.name, settings.namespace), params, rows, timeout)
        return {**result, "template": body.name}

    return app


app = create_app()  # no I/O at import: the Spark Connect session is created on first use

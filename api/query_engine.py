"""Shared Spark Connect execution path for the HTTP API and the natural-language layer.

One Spark Connect session per Engine, created lazily and recreated after connection loss.
The session's namespace is set once at creation and never changed by requests. Each query
runs in a worker thread with its own Spark Connect operation tag: tags are thread-local in
the client, so interrupting one request's tag cannot affect another request.
"""

import logging
import math
import re
import socket
import threading
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from urllib.parse import urlparse

log = logging.getLogger("api.engine")


class EngineError(Exception):
    """A failed query: machine-readable `code`, human `message`, and the HTTP `status` to return."""

    def __init__(self, code: str, message: str, status: int):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


@dataclass
class Result:
    columns: list[dict]
    rows: list[list]
    truncated: bool


# Spark Connect URLs, IPv4 addresses (with optional port) and host:port pairs.
_CONNECTION_DETAILS = re.compile(r"sc://\S+|\b\d{1,3}(\.\d{1,3}){3}(:\d+)?\b|\b[\w.-]+:\d{2,5}\b")


def sanitize(message: str) -> str:
    """First line of an engine error, without connection details, bounded in length."""
    first_line = (message or "").strip().splitlines()[0] if message else "query failed"
    return _CONNECTION_DETAILS.sub("<internal>", first_line)[:300]


def to_json_value(value):
    """JSON-safe value: UTC timestamps with Z, dates, decimals as exact strings, NaN/Inf as null."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(UTC).replace(tzinfo=None)
        return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # the API process runs with TZ=UTC
    if isinstance(value, date):
        return value.isoformat()
    raise EngineError("unsupported_result_type", f"unsupported value type {type(value).__name__}", 400)


_CANCELLED_MARKERS = ("OPERATION_CANCELED", "INTERRUPTED", "cancelled", "canceled")
_UNAVAILABLE_MARKERS = ("UNAVAILABLE", "Connection refused", "SESSION_NOT_FOUND", "SESSION_CLOSED",
                        "SESSION_CHANGED", "NO_ACTIVE_SESSION", "INVALID_HANDLE",
                        "Failed to connect", "Socket closed")


class Engine:
    """Lazily created Spark Connect session, shared by all requests."""

    def __init__(self, remote: str, namespace: str, connect_timeout: float = 3.0):
        self.remote, self.namespace, self.connect_timeout = remote, namespace, connect_timeout
        parsed = urlparse(remote.replace("sc://", "http://", 1))
        self.host, self.port = parsed.hostname, parsed.port or 15002
        self._spark = None
        self._lock = threading.Lock()

    def reachable(self) -> bool:
        try:
            with socket.create_connection((self.host, self.port), timeout=self.connect_timeout):
                return True
        except OSError:
            return False

    def session(self):
        with self._lock:
            if self._spark is None:
                if not self.reachable():
                    raise EngineError("engine_unavailable", "query engine is not reachable", 503)
                from pyspark.sql import SparkSession
                spark = SparkSession.builder.remote(self.remote).create()
                spark.sql(f"USE {self.namespace}")  # once per session, never per request
                self._spark = spark
                log.info("spark connect session created spark_version=%s", spark.version)
            return self._spark

    def reset(self) -> None:
        with self._lock:
            spark, self._spark = self._spark, None
        if spark is not None:
            try:
                spark.stop()
            except Exception:  # noqa: BLE001 - the server may already be gone
                pass

    def interrupt(self, tag: str) -> list:
        """Interrupt the operations carrying `tag`. Returns the interrupted operation ids."""
        spark = self._spark
        if spark is None:
            return []
        try:
            return list(spark.interruptTag(tag))
        except Exception as error:  # noqa: BLE001
            log.warning("interrupt failed tag=%s error=%s", tag, sanitize(str(error)))
            return []

    def version(self) -> str:
        return self.session().version

    def execute(self, sql: str, args: dict | None, max_rows: int, tag: str,
                deadline: float | None = None) -> Result:
        """Run in a worker thread. Fetches max_rows + 1 rows to detect truncation.

        If the session went stale (e.g. the Spark Connect server restarted) and the server is
        reachable again, retry once on a fresh session, but only if the request deadline
        (time.monotonic() value) has not passed, so a retry never extends a timed-out request.
        """
        try:
            return self._execute(sql, args, max_rows, tag)
        except EngineError as error:
            if error.code != "engine_unavailable":
                raise
            if deadline is not None and time.monotonic() >= deadline:
                raise
            if not self.reachable():
                raise
            log.info("retrying on a new spark connect session")
            return self._execute(sql, args, max_rows, tag)

    def _execute(self, sql: str, args: dict | None, max_rows: int, tag: str) -> Result:
        from pyspark.sql import types as T

        spark = self.session()
        spark.addTag(tag)  # thread-local: applies to operations started by this thread only
        try:
            dataframe = spark.sql(sql, args=args or None)
            non_scalar_types = (T.ArrayType, T.MapType, T.StructType, T.BinaryType)
            unsupported = [field.name for field in dataframe.schema.fields if isinstance(field.dataType, non_scalar_types)]
            if unsupported:
                raise EngineError("unsupported_result_type",
                                  f"columns {unsupported} have array/map/struct/binary types: select scalar columns", 400)
            rows = dataframe.limit(max_rows + 1).collect()
            columns = [{"name": field.name, "type": field.dataType.simpleString()} for field in dataframe.schema.fields]
        except EngineError:
            raise
        except Exception as error:  # noqa: BLE001 - translated into a structured error
            raise self._translate(error) from None
        finally:
            spark.removeTag(tag)
        truncated = len(rows) > max_rows
        json_rows = [[to_json_value(value) for value in row] for row in rows[:max_rows]]
        return Result(columns, json_rows, truncated)

    def _translate(self, error: Exception) -> EngineError:
        """Map a Spark Connect exception to a structured error (by message markers)."""
        text = str(error)
        name = type(error).__name__
        if any(marker in text for marker in _CANCELLED_MARKERS):
            return EngineError("cancelled", "query was cancelled", 499)
        if any(marker in text for marker in _UNAVAILABLE_MARKERS):
            self.reset()  # the next request opens a new session
            return EngineError("engine_unavailable", "query engine is not reachable", 503)
        if name in ("AnalysisException", "ParseException") or "AnalysisException" in text:
            return EngineError("query_error", sanitize(text), 400)
        log.error("query failed: %s: %s", name, sanitize(text))
        return EngineError("query_failed", "query failed", 500)

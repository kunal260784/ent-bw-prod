"""Reusable logging for the PDFProject ETL framework.

Python stdlib logging emitted as JSON lines to stdout: one JSON object per
log line, captured automatically in notebook cell output and in Lakeflow Job
task logs. INFO is the production default level.

Standardized JSON fields per line:
  ts, level, logger, message                 (always present)
  env, target_table, loadid, event           (run context, when known)
  error, stack_trace                         (on failures, via logger.exception)

Usage:
  setup_logging()                      # once, before lib imports emit logs
  set_run_context(env=..., target_table=..., loadid=...)

Library modules never touch this file directly; they only do the standard
  import logging
  logger = logging.getLogger(__name__)
"""
import contextvars
import json
import logging
import sys
from datetime import datetime, timezone

# Run-context fields attached to every log line of the current execution
# (e.g. one silver table load). Set via set_run_context().
CONTEXT_FIELDS = ("env", "target_table", "loadid", "event")

# Per-thread run context (contextvars): parallel table loads each keep their
# own env/target_table/loadid. Plain threads start with an empty context, so
# each parallel worker must call set_run_context() itself (env + target_table
# + loadid, in that worker) for its lines to carry its context.
_run_context = contextvars.ContextVar("etl_run_context", default=None)


class JsonFormatter(logging.Formatter):
    """Format each LogRecord as a single JSON object on one line."""

    def format(self, record):
        entry = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        for field in CONTEXT_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                entry[field] = value

        if record.exc_info:
            entry["error"] = repr(record.exc_info[1])
            entry["stack_trace"] = self.formatException(record.exc_info)

        return json.dumps(entry, default=str)


class JsonLineHandler(logging.StreamHandler):
    """StreamHandler that injects run-context fields before formatting.

    Context is read per record from the CURRENT thread's contextvar, so
    parallel table loads never stamp each other's env/target_table/loadid.
    """

    def __init__(self, stream=None):
        super().__init__(stream)

    def emit(self, record):
        context = _run_context.get() or {}
        for field in CONTEXT_FIELDS:
            if getattr(record, field, None) is None and context.get(field) is not None:
                setattr(record, field, context[field])
        super().emit(record)


def _find_handler() -> JsonLineHandler:
    """Return this framework's JSON handler on the root logger, if present.

    Matched by tag attribute and class NAME rather than isinstance: reloading
    this module creates a new class object, so isinstance would not match
    handlers installed by a previous module version.
    """
    for handler in logging.getLogger().handlers:
        if getattr(handler, "_loggerutil_json", False) or type(handler).__name__ == "JsonLineHandler":
            return handler
    return None


def setup_logging(level: str = "INFO", stream=None) -> logging.Logger:
    """Configure the root logger with exactly one JSON-lines stdout handler.

    Idempotent and safe across importlib.reload: any handler previously
    installed by this framework (from any module version) is removed first,
    so log lines are never emitted twice. INFO is the production default;
    pass level="DEBUG" (or any stdlib level name) to raise verbosity.
    """
    root = logging.getLogger()
    level_value = getattr(logging, str(level).upper(), logging.INFO)

    stale = [h for h in root.handlers if getattr(h, "_loggerutil_json", False) or type(h).__name__ == "JsonLineHandler"]
    for handler in stale:
        root.removeHandler(handler)

    handler = JsonLineHandler(stream or sys.stdout)
    handler._loggerutil_json = True
    handler.setFormatter(JsonFormatter())
    handler.setLevel(level_value)
    root.addHandler(handler)

    root.setLevel(level_value)
    return root


def set_run_context(**context):
    """Attach run-context fields to every subsequent log line of this thread.

    Thread-safe for parallel table loads: context is stored per thread
    (contextvars), so concurrently running tables never overwrite each
    other's env/target_table/loadid. Plain threads start with an empty
    context (they do NOT inherit the parent's), so a parallel worker must
    call set_run_context(env=..., target_table=...) at its start.

    Supported fields: env, target_table, loadid (event is set per log call
    via extra={"event": ...}). None values are ignored so a field can be
    filled in later (e.g. loadid once the batch is read).
    """
    for key in context:
        if key not in CONTEXT_FIELDS:
            raise ValueError(
                f"Unsupported context field '{key}'; allowed: {', '.join(CONTEXT_FIELDS)}")

    merged = dict(_run_context.get() or {})
    merged.update({k: v for k, v in context.items() if v is not None})
    _run_context.set(merged)

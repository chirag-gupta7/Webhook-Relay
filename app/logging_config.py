import json
import logging
from datetime import datetime, timezone

_EXTRA_FIELDS = (
    "event",
    "webhook_id",
    "cycle",
    "attempt_number",
    "source",
    "delivery_id",
    "duration_ms",
    "outcome",
    "http_status",
    "error_category",
    "job_id",
    "method",
    "path",
    "status_code",
    "remote_addr",
    "count",
    "interval",
    "queue",
    "due",
    "enqueued",
    "enqueue_failed",
    "repaired_webhooks",
    "expired_leases_recovered",
)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname.lower(),
            "logger": record.name,
            "event": record.getMessage(),
        }
        for field in _EXTRA_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                data[field] = value
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, default=str)


def configure_logging(app) -> None:
    level = getattr(logging, app.config.get("LOG_LEVEL", "INFO"), logging.INFO)
    formatter = (
        JsonFormatter()
        if app.config.get("LOG_FORMAT", "json") == "json"
        else logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )

    handler = logging.StreamHandler()
    handler.setFormatter(formatter)

    root = logging.getLogger()
    if not root.handlers:
        root.addHandler(handler)
    root.setLevel(level)

    app.logger.handlers = [handler]
    app.logger.setLevel(level)
    app.logger.propagate = False

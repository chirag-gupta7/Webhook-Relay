import time

from flask import Blueprint, current_app, jsonify, make_response
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError

from app.extensions import db
from app.models import IncomingWebhook, RetryAttempt

health_bp = Blueprint("health", __name__)


@health_bp.get("/healthz")
def healthz():
    return jsonify({"status": "ok"})


@health_bp.get("/readyz")
def readyz():
    checks = {"database": "ok", "redis": "ok"}
    status_code = 200

    try:
        db.session.execute(text("SELECT 1"))
    except SQLAlchemyError:
        db.session.rollback()
        checks["database"] = "unavailable"
        status_code = 503

    try:
        redis_conn = current_app.extensions.get("redis")
        if redis_conn is None or not redis_conn.ping():
            raise RuntimeError("redis ping failed")
    except Exception:
        checks["redis"] = "unavailable"
        status_code = 503

    return jsonify({"status": "ok" if status_code == 200 else "degraded", "checks": checks}), status_code


@health_bp.get("/metrics")
def metrics():
    try:
        webhook_counts = dict(
            db.session.execute(
                select(IncomingWebhook.status, func.count(IncomingWebhook.id)).group_by(
                    IncomingWebhook.status
                )
            ).all()
        )
        attempt_counts = dict(
            db.session.execute(
                select(RetryAttempt.status, func.count(RetryAttempt.id)).group_by(
                    RetryAttempt.status
                )
            ).all()
        )
        duration_sum, duration_count = db.session.execute(
            select(
                func.coalesce(func.sum(RetryAttempt.duration_ms), 0),
                func.count(RetryAttempt.duration_ms),
            )
        ).one()
    except SQLAlchemyError:
        db.session.rollback()
        return make_response("# metrics unavailable\n", 503)

    lines = [
        "# HELP webhook_relay_webhooks_total Incoming webhooks by status.",
        "# TYPE webhook_relay_webhooks_total gauge",
    ]
    for status in ("active", "delivered", "dead_letter"):
        lines.append(
            f'webhook_relay_webhooks_total{{status="{status}"}} {webhook_counts.get(status, 0)}'
        )
    lines += [
        "# HELP webhook_relay_attempts_total Delivery attempts by status.",
        "# TYPE webhook_relay_attempts_total gauge",
    ]
    for status in ("pending", "processing", "failed", "delivered"):
        lines.append(
            f'webhook_relay_attempts_total{{status="{status}"}} {attempt_counts.get(status, 0)}'
        )
    lines += [
        "# HELP webhook_relay_delivery_duration_ms_sum Total delivery duration.",
        "# TYPE webhook_relay_delivery_duration_ms_sum counter",
        f"webhook_relay_delivery_duration_ms_sum {int(duration_sum or 0)}",
        "# HELP webhook_relay_delivery_duration_ms_count Completed delivery attempts.",
        "# TYPE webhook_relay_delivery_duration_ms_count counter",
        f"webhook_relay_delivery_duration_ms_count {int(duration_count or 0)}",
        "# HELP webhook_relay_dead_letter_total Dead-lettered webhooks.",
        "# TYPE webhook_relay_dead_letter_total gauge",
        f"webhook_relay_dead_letter_total {webhook_counts.get('dead_letter', 0)}",
        "# HELP webhook_relay_uptime_seconds Process uptime.",
        "# TYPE webhook_relay_uptime_seconds gauge",
        f"webhook_relay_uptime_seconds {int(time.time() - current_app.config.get('STARTED_AT', time.time()))}",
    ]
    response = make_response("\n".join(lines) + "\n", 200)
    response.headers["Content-Type"] = "text/plain; version=0.0.4; charset=utf-8"
    return response

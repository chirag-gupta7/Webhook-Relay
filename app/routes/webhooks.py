import json
import logging

from flask import Blueprint, current_app, jsonify, request
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.extensions import db
from app.models import Destination, IncomingWebhook
from app.queueing import enqueue_delivery
from app.ratelimit import check_rate_limit
from app.security import verify_signature

webhooks_bp = Blueprint("webhooks", __name__)
logger = logging.getLogger("webhook_relay.ingest")


def _log(event: str, **extra) -> None:
    logger.info(event, extra={"event": event, **extra})


@webhooks_bp.route("/webhooks/<source>", methods=["POST"])
def receive_webhook(source: str):
    raw_body = request.get_data(cache=True)

    destination = db.session.execute(
        db.select(Destination).where(
            Destination.source == source,
            Destination.is_active.is_(True),
        )
    ).scalar_one_or_none()
    if destination is None:
        _log("webhook_rejected", source=source, outcome="unknown_source")
        return jsonify({"error": "source is not configured"}), 404

    signature = request.headers.get("X-Hub-Signature-256")
    if not signature:
        _log("webhook_rejected", source=source, outcome="missing_signature")
        return jsonify({"error": "missing signature"}), 401
    if not verify_signature(destination.secret_token, raw_body, signature):
        _log("webhook_rejected", source=source, outcome="invalid_signature")
        return jsonify({"error": "invalid signature"}), 401

    delivery_id = (request.headers.get("X-GitHub-Delivery") or "").strip()
    if not delivery_id or len(delivery_id) > 255:
        _log("webhook_rejected", source=source, outcome="invalid_delivery_id")
        return jsonify({"error": "missing or invalid X-GitHub-Delivery header"}), 400

    limit = current_app.config["WEBHOOK_RATE_LIMIT_PER_MINUTE"]
    if not check_rate_limit(
        current_app.extensions.get("redis"),
        f"webhook:{source}",
        limit,
        60,
    ):
        _log("webhook_rejected", source=source, outcome="rate_limited")
        response = jsonify({"error": "rate limit exceeded"})
        response.status_code = 429
        response.headers["Retry-After"] = "60"
        return response

    try:
        payload = json.loads(raw_body)
    except (ValueError, UnicodeDecodeError):
        _log(
            "webhook_rejected",
            source=source,
            delivery_id=delivery_id,
            outcome="invalid_json",
        )
        return jsonify({"error": "payload is not valid JSON"}), 400
    if not isinstance(payload, dict):
        _log(
            "webhook_rejected",
            source=source,
            delivery_id=delivery_id,
            outcome="payload_not_object",
        )
        return jsonify({"error": "payload must be a JSON object"}), 400

    statement = (
        pg_insert(IncomingWebhook)
        .values(
            source=source,
            source_id=delivery_id,
            payload=payload,
            status="active",
            cycle=1,
        )
        .on_conflict_do_nothing(
            index_elements=["source", "source_id"],
        )
        .returning(IncomingWebhook.id)
    )
    webhook_id = db.session.execute(statement).scalar_one_or_none()
    db.session.commit()

    if webhook_id is None:
        _log(
            "webhook_duplicate",
            source=source,
            delivery_id=delivery_id,
        )
        return jsonify({"status": "duplicate"}), 200

    job_id = enqueue_delivery(webhook_id)
    _log(
        "webhook_accepted",
        source=source,
        delivery_id=delivery_id,
        webhook_id=webhook_id,
        job_id=job_id,
        outcome="enqueued" if job_id else "pending_reconciliation",
    )
    return (
        jsonify(
            {
                "status": "accepted",
                "id": webhook_id,
                "queued": job_id is not None,
            }
        ),
        202,
    )

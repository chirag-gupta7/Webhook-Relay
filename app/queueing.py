import logging

from flask import current_app
from sqlalchemy import func, select

from app.extensions import db
from app.models import IncomingWebhook, RetryAttempt

logger = logging.getLogger("webhook_relay.queue")


def _job_identity(webhook_id: int) -> tuple[str, str] | None:
    webhook = db.session.get(IncomingWebhook, webhook_id)
    if webhook is None or webhook.status != "active":
        return None
    latest_number = db.session.execute(
        select(func.max(RetryAttempt.attempt_number)).where(
            RetryAttempt.incoming_webhook_id == webhook_id,
            RetryAttempt.cycle == webhook.cycle,
        )
    ).scalar_one()
    next_attempt = (latest_number or 0) + 1
    identity = f"c{webhook.cycle}:a{next_attempt}"
    return identity, f"relay:enqueue:{webhook_id}:{identity}"


def enqueue_delivery(webhook_id: int) -> str | None:
    """Best-effort enqueue with a short Redis dedupe window.

    PostgreSQL remains the source of owed work. The dedupe lock prevents the
    reconciler from adding the same pending job every poll while a worker is
    temporarily unavailable. A failed enqueue deletes the lock immediately.
    """
    try:
        job_identity = _job_identity(webhook_id)
        if job_identity is None:
            return None
        identity, lock_key = job_identity

        redis_conn = current_app.extensions.get("redis")
        # Fail fast during a Redis outage instead of issuing a multi-command
        # enqueue that blocks ingestion for several seconds.
        if redis_conn is None or not redis_conn.ping():
            logger.warning(
                "delivery_enqueue_failed",
                extra={
                    "event": "delivery_enqueue_failed",
                    "webhook_id": webhook_id,
                    "error_category": "redis_unavailable",
                },
            )
            return None

        acquired = redis_conn.set(
            lock_key,
            "1",
            nx=True,
            ex=current_app.config["ENQUEUE_DEDUPE_SECONDS"],
        )
        if not acquired:
            logger.info(
                "delivery_enqueue_deduplicated",
                extra={
                    "event": "delivery_enqueue_deduplicated",
                    "webhook_id": webhook_id,
                },
            )
            return lock_key

        try:
            queue = current_app.extensions["delivery_queue"]
            job = queue.enqueue(
                "app.jobs.deliver_webhook",
                webhook_id,
                job_timeout=60,
            )
        except Exception:
            redis_conn.delete(lock_key)
            raise

        logger.info(
            "delivery_enqueued",
            extra={
                "event": "delivery_enqueued",
                "webhook_id": webhook_id,
                "job_id": job.id,
            },
        )
        return job.id
    except Exception:
        logger.exception(
            "delivery_enqueue_failed",
            extra={
                "event": "delivery_enqueue_failed",
                "webhook_id": webhook_id,
            },
        )
        return None

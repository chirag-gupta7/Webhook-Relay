import logging
from datetime import datetime
from typing import Optional

from sqlalchemy import and_, func, or_, select, update

from app.extensions import db
from app.models import IncomingWebhook, RetryAttempt
from app.queueing import enqueue_delivery
from app.retry import calculate_next_retry, utcnow

logger = logging.getLogger("webhook_relay.reconciler")


def recover_expired_leases(
    now: Optional[datetime] = None, limit: int = 100
) -> int:
    """Finalize attempts whose worker lease expired, without a sixth attempt."""
    now = now or utcnow()
    rows = db.session.execute(
        select(RetryAttempt, IncomingWebhook)
        .join(
            IncomingWebhook,
            IncomingWebhook.id == RetryAttempt.incoming_webhook_id,
        )
        .where(
            RetryAttempt.status == "processing",
            RetryAttempt.lease_expires_at.is_not(None),
            RetryAttempt.lease_expires_at <= now,
            IncomingWebhook.status == "active",
        )
        .order_by(RetryAttempt.lease_expires_at)
        .limit(limit)
        # Lock webhooks first (same order as claim/finalize) to avoid deadlocks
        # with a worker finalizing the same attempt.
        .with_for_update(skip_locked=True, of=IncomingWebhook)
    ).all()

    for attempt, webhook in rows:
        attempt.status = "failed"
        attempt.lease_expires_at = None
        attempt.error_message = "worker_lease_expired: delivery result unknown"
        attempt.next_retry_at = calculate_next_retry(attempt.attempt_number, now)
        if attempt.next_retry_at is None:
            webhook.status = "dead_letter"

    if rows:
        db.session.commit()
        logger.warning(
            "expired_leases_recovered",
            extra={"event": "expired_leases_recovered", "count": len(rows)},
        )
    return len(rows)


def _latest_status_subquery():
    return (
        select(RetryAttempt.status)
        .where(
            RetryAttempt.incoming_webhook_id == IncomingWebhook.id,
            RetryAttempt.cycle == IncomingWebhook.cycle,
        )
        .order_by(RetryAttempt.attempt_number.desc())
        .limit(1)
        .correlate(IncomingWebhook)
        .scalar_subquery()
    )


def repair_inconsistent_webhooks() -> int:
    """Repair statuses left inconsistent by a crash between two writes."""
    repaired = 0
    delivered = db.session.execute(
        update(IncomingWebhook)
        .where(
            IncomingWebhook.status == "active",
            _latest_status_subquery() == "delivered",
        )
        .values(status="delivered")
    )
    repaired += delivered.rowcount or 0

    dead = db.session.execute(
        update(IncomingWebhook)
        .where(
            IncomingWebhook.status == "active",
            _latest_status_subquery() == "failed",
            select(RetryAttempt.next_retry_at)
            .where(
                RetryAttempt.incoming_webhook_id == IncomingWebhook.id,
                RetryAttempt.cycle == IncomingWebhook.cycle,
            )
            .order_by(RetryAttempt.attempt_number.desc())
            .limit(1)
            .correlate(IncomingWebhook)
            .scalar_subquery()
            .is_(None),
        )
        .values(status="dead_letter")
    )
    repaired += dead.rowcount or 0
    if repaired:
        db.session.commit()
    return repaired


def find_due_webhook_ids(
    now: Optional[datetime] = None, limit: int = 100
) -> list[int]:
    """Find active webhooks with deliverable work.

    Includes never-enqueued webhooks (the DB/Redis outage gap), failed attempts
    whose backoff elapsed, and expired processing leases.
    """
    now = now or utcnow()
    latest = (
        select(
            RetryAttempt.incoming_webhook_id.label("webhook_id"),
            RetryAttempt.cycle.label("cycle"),
            RetryAttempt.status.label("status"),
            RetryAttempt.next_retry_at.label("next_retry_at"),
            RetryAttempt.lease_expires_at.label("lease_expires_at"),
            func.row_number()
            .over(
                partition_by=(
                    RetryAttempt.incoming_webhook_id,
                    RetryAttempt.cycle,
                ),
                order_by=RetryAttempt.attempt_number.desc(),
            )
            .label("rn"),
        )
        .subquery()
    )

    stmt = (
        select(IncomingWebhook.id)
        .outerjoin(
            latest,
            and_(
                latest.c.webhook_id == IncomingWebhook.id,
                latest.c.cycle == IncomingWebhook.cycle,
                latest.c.rn == 1,
            ),
        )
        .where(
            IncomingWebhook.status == "active",
            or_(
                latest.c.webhook_id.is_(None),
                latest.c.status == "pending",
                and_(
                    latest.c.status == "failed",
                    latest.c.next_retry_at.is_not(None),
                    latest.c.next_retry_at <= now,
                ),
                and_(
                    latest.c.status == "processing",
                    latest.c.lease_expires_at.is_not(None),
                    latest.c.lease_expires_at <= now,
                ),
            ),
        )
        .order_by(IncomingWebhook.received_at)
        .limit(limit)
    )
    return list(db.session.execute(stmt).scalars())


def reconcile_deliveries(
    now: Optional[datetime] = None,
    limit: int = 100,
    enqueue: bool = True,
) -> dict:
    """One reconciliation pass: recover, repair, and enqueue due work."""
    now = now or utcnow()
    stats = {
        "expired_leases_recovered": recover_expired_leases(now, limit),
        "repaired_webhooks": repair_inconsistent_webhooks(),
        "due": 0,
        "enqueued": 0,
        "enqueue_failed": 0,
    }

    due_ids = find_due_webhook_ids(now, limit)
    stats["due"] = len(due_ids)
    if enqueue:
        for webhook_id in due_ids:
            if enqueue_delivery(webhook_id):
                stats["enqueued"] += 1
            else:
                # Do not spend the whole pass timing out against a dead Redis.
                stats["enqueue_failed"] = len(due_ids) - stats["enqueued"]
                break

    logger.info(
        "reconciliation_completed",
        extra={"event": "reconciliation_completed", **stats},
    )
    return stats

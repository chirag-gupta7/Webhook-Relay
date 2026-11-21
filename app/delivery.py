import logging
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from sqlalchemy import select, update

from app.extensions import db
from app.models import Destination, IncomingWebhook, ManualRetry, RetryAttempt
from app.retry import MAX_ATTEMPTS, calculate_next_retry, utcnow

logger = logging.getLogger("webhook_relay.delivery")

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


@dataclass(frozen=True)
class DeliveryClaim:
    webhook_id: int
    attempt_id: int
    destination_id: int
    source: str
    source_id: str
    payload: dict
    destination_url: str
    cycle: int
    attempt_number: int


@dataclass(frozen=True)
class ClaimResult:
    status: str
    claim: Optional[DeliveryClaim] = None


@dataclass(frozen=True)
class ManualRetryResult:
    ok: bool
    message: str
    cycle: Optional[int] = None


def sanitize_text(value, limit: int = 500) -> Optional[str]:
    if value is None:
        return None
    text = _CONTROL_CHARS_RE.sub(" ", str(value))
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit] or None


def _had_delivery_attempts(attempts) -> int:
    return max((attempt.attempt_number for attempt in attempts), default=0)


def claim_delivery(
    webhook_id: int, now: Optional[datetime] = None
) -> ClaimResult:
    """Reserve the next attempt for a webhook, or explain why it is not due.

    The webhook row is locked only for the short bookkeeping transaction. No
    network call happens while the lock is held.
    """
    now = now or utcnow()

    webhook = db.session.execute(
        select(IncomingWebhook)
        .where(IncomingWebhook.id == webhook_id)
        .with_for_update()
    ).scalar_one_or_none()
    if webhook is None:
        db.session.rollback()
        return ClaimResult("webhook_not_found")
    if webhook.status != "active":
        db.session.rollback()
        return ClaimResult(f"webhook_{webhook.status}")

    destination = db.session.execute(
        select(Destination).where(Destination.source == webhook.source)
    ).scalar_one_or_none()

    attempts = list(
        db.session.execute(
            select(RetryAttempt)
            .where(
                RetryAttempt.incoming_webhook_id == webhook.id,
                RetryAttempt.cycle == webhook.cycle,
            )
            .order_by(RetryAttempt.attempt_number)
        ).scalars()
    )
    latest = attempts[-1] if attempts else None

    if latest is not None:
        if latest.status == "processing":
            lease_active = (
                latest.lease_expires_at is not None
                and latest.lease_expires_at > now
            )
            if lease_active:
                db.session.rollback()
                return ClaimResult("already_processing")

            # The worker died or lost the response after claiming this attempt.
            latest.status = "failed"
            latest.lease_expires_at = None
            latest.error_message = "worker_lease_expired: delivery result unknown"
            latest.next_retry_at = calculate_next_retry(latest.attempt_number, now)
            if latest.next_retry_at is None:
                webhook.status = "dead_letter"
            log_ids = (
                webhook.id,
                webhook.source,
                webhook.source_id,
                latest.attempt_number,
                webhook.cycle,
            )
            db.session.commit()
            logger.warning(
                "worker_lease_recovered",
                extra={
                    "event": "worker_lease_recovered",
                    "webhook_id": log_ids[0],
                    "source": log_ids[1],
                    "delivery_id": log_ids[2],
                    "attempt_number": log_ids[3],
                    "cycle": log_ids[4],
                },
            )
            return ClaimResult("lease_expired_recovered")

        if latest.status == "delivered":
            webhook.status = "delivered"
            db.session.commit()
            return ClaimResult("already_delivered")

        if latest.status == "pending":
            latest.status = "failed"
            latest.error_message = "attempt_never_started: recovered by claim"
            latest.next_retry_at = calculate_next_retry(latest.attempt_number, now)
            if latest.next_retry_at is None:
                webhook.status = "dead_letter"
            db.session.commit()
            return ClaimResult("stale_pending_recovered")

        if latest.status == "failed":
            if latest.next_retry_at is None:
                webhook.status = "dead_letter"
                db.session.commit()
                return ClaimResult("retry_budget_exhausted")
            if latest.next_retry_at > now:
                db.session.rollback()
                return ClaimResult("not_due")

    if _had_delivery_attempts(attempts) >= MAX_ATTEMPTS:
        webhook.status = "dead_letter"
        db.session.commit()
        return ClaimResult("retry_budget_exhausted")

    next_attempt_number = (latest.attempt_number + 1) if latest else 1

    if destination is None:
        # Nothing was attempted: there is no destination row to reference.
        webhook.status = "dead_letter"
        db.session.commit()
        return ClaimResult("destination_unavailable")

    if not destination.is_active:
        attempt = RetryAttempt(
            incoming_webhook_id=webhook.id,
            destination_id=destination.id,
            cycle=webhook.cycle,
            attempt_number=next_attempt_number,
            status="failed",
            error_message="destination_unavailable: destination is disabled",
            attempted_at=now,
            duration_ms=0,
            next_retry_at=None,
        )
        db.session.add(attempt)
        webhook.status = "dead_letter"
        db.session.commit()
        return ClaimResult("destination_unavailable")

    attempt = RetryAttempt(
        incoming_webhook_id=webhook.id,
        destination_id=destination.id,
        cycle=webhook.cycle,
        attempt_number=next_attempt_number,
        status="processing",
        attempted_at=now,
        lease_expires_at=now + timedelta(seconds=_lease_seconds()),
    )
    db.session.add(attempt)
    # Capture the claim before committing so no lazy refresh keeps a DB
    # transaction open during the outbound HTTP call.
    db.session.flush()
    claim = DeliveryClaim(
        webhook_id=webhook.id,
        attempt_id=attempt.id,
        destination_id=destination.id,
        source=webhook.source,
        source_id=webhook.source_id,
        payload=webhook.payload,
        destination_url=destination.url,
        cycle=webhook.cycle,
        attempt_number=next_attempt_number,
    )
    db.session.commit()
    return ClaimResult("claimed", claim)


def _lease_seconds() -> int:
    from flask import current_app

    return current_app.config["DELIVERY_LEASE_SECONDS"]


def _load_locked(claim: DeliveryClaim):
    webhook = db.session.execute(
        select(IncomingWebhook)
        .where(IncomingWebhook.id == claim.webhook_id)
        .with_for_update()
    ).scalar_one_or_none()
    attempt = db.session.execute(
        select(RetryAttempt)
        .where(RetryAttempt.id == claim.attempt_id)
        .with_for_update()
    ).scalar_one_or_none()
    return webhook, attempt


def record_delivery_success(
    claim: DeliveryClaim,
    *,
    status_code: int,
    response_text: Optional[str],
    duration_ms: int,
) -> str:
    webhook, attempt = _load_locked(claim)
    if attempt is None or attempt.status != "processing":
        db.session.rollback()
        return "stale_attempt"

    attempt.status = "delivered"
    attempt.response_code = status_code
    attempt.response_message = sanitize_text(response_text)
    attempt.error_message = None
    attempt.duration_ms = duration_ms
    attempt.next_retry_at = None
    attempt.lease_expires_at = None

    if webhook is not None and webhook.status == "active":
        webhook.status = "delivered"
    db.session.commit()
    return "delivered"


def record_delivery_failure(
    claim: DeliveryClaim,
    *,
    error_category: str,
    error_message: Optional[str] = None,
    status_code: Optional[int] = None,
    response_text: Optional[str] = None,
    duration_ms: int = 0,
    retryable: bool = True,
    now: Optional[datetime] = None,
) -> str:
    now = now or utcnow()
    webhook, attempt = _load_locked(claim)
    if attempt is None or attempt.status != "processing":
        db.session.rollback()
        return "stale_attempt"

    detail = sanitize_text(error_message or error_category) or error_category
    attempt.status = "failed"
    attempt.response_code = status_code
    attempt.response_message = sanitize_text(response_text)
    attempt.error_message = sanitize_text(f"{error_category}: {detail}")
    attempt.duration_ms = duration_ms
    attempt.lease_expires_at = None

    if retryable:
        attempt.next_retry_at = calculate_next_retry(attempt.attempt_number, now)
    else:
        attempt.next_retry_at = None

    if attempt.next_retry_at is None and webhook is not None:
        webhook.status = "dead_letter"

    db.session.commit()
    return "dead_lettered" if attempt.next_retry_at is None else "retry_scheduled"


def start_manual_retry(webhook_id: int, actor: str) -> ManualRetryResult:
    """Start a new delivery cycle for a dead-lettered webhook.

    The guarded UPDATE makes concurrent manual retries idempotent: exactly one
    request can move the webhook out of ``dead_letter``.
    """
    result = db.session.execute(
        update(IncomingWebhook)
        .where(
            IncomingWebhook.id == webhook_id,
            IncomingWebhook.status == "dead_letter",
        )
        .values(status="active", cycle=IncomingWebhook.cycle + 1)
        .returning(IncomingWebhook.cycle)
    ).first()

    if result is None:
        db.session.rollback()
        webhook = db.session.get(IncomingWebhook, webhook_id)
        if webhook is None:
            return ManualRetryResult(False, "Webhook not found.")
        if webhook.status == "delivered":
            return ManualRetryResult(False, "Delivered webhooks cannot be retried.")
        return ManualRetryResult(False, "Webhook is not eligible for a manual retry.")

    new_cycle = result[0]
    db.session.add(
        ManualRetry(
            incoming_webhook_id=webhook_id,
            actor=actor,
            new_cycle=new_cycle,
        )
    )
    db.session.commit()

    from app.queueing import enqueue_delivery

    enqueue_delivery(webhook_id)
    return ManualRetryResult(
        True,
        f"Manual retry started as cycle {new_cycle}.",
        new_cycle,
    )

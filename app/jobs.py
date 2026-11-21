import logging
import time
from typing import Optional

import requests
from flask import current_app, has_app_context

from app.delivery import (
    ClaimResult,
    claim_delivery,
    record_delivery_failure,
    record_delivery_success,
)
from app.extensions import db
from app.url_safety import (
    DestinationResolutionError,
    UnsafeDestinationError,
    validate_destination_url,
)

logger = logging.getLogger("webhook_relay.jobs")

_CATEGORY_BY_EXCEPTION = (
    (requests.exceptions.Timeout, "timeout"),
    (requests.exceptions.ConnectionError, "connection_error"),
    (requests.exceptions.RequestException, "request_error"),
)


def deliver_webhook(incoming_webhook_id: int) -> dict:
    """RQ entry point. Creates its own app context when run by a worker."""
    if has_app_context():
        return _deliver(incoming_webhook_id)

    from app import create_app

    app = create_app()
    with app.app_context():
        return _deliver(incoming_webhook_id)


def _categorize_exception(exc: Exception) -> str:
    for exception_type, category in _CATEGORY_BY_EXCEPTION:
        if isinstance(exc, exception_type):
            return category
    return "unexpected_error"


def _log_skip(webhook_id: int, result: ClaimResult) -> None:
    level = logging.INFO if result.status in {"already_delivered", "not_due"} else logging.WARNING
    logger.log(
        level,
        "delivery_skipped",
        extra={
            "event": "delivery_skipped",
            "webhook_id": webhook_id,
            "outcome": result.status,
        },
    )


def _read_response_preview(response, limit: int = 500) -> str:
    """Read a small response preview instead of buffering an arbitrary body."""
    encoding = response.encoding or "utf-8"
    chunks = []
    total = 0
    try:
        for chunk in response.iter_content(chunk_size=256):
            if not chunk:
                continue
            chunks.append(chunk)
            total += len(chunk)
            if total >= limit:
                break
    finally:
        response.close()
    return b"".join(chunks)[:limit].decode(encoding, errors="replace")


def _deliver(incoming_webhook_id: int) -> dict:
    try:
        result = claim_delivery(incoming_webhook_id)
        if result.status != "claimed" or result.claim is None:
            _log_skip(incoming_webhook_id, result)
            return {"status": "skipped", "reason": result.status}

        claim = result.claim
        started = time.monotonic()
        log_extra = {
            "webhook_id": claim.webhook_id,
            "source": claim.source,
            "delivery_id": claim.source_id,
            "attempt_number": claim.attempt_number,
            "cycle": claim.cycle,
        }
        logger.info("delivery_attempt_started", extra={"event": "delivery_attempt_started", **log_extra})

        try:
            validate_destination_url(
                claim.destination_url,
                allow_private=current_app.config["ALLOW_PRIVATE_DESTINATIONS"],
                require_https=current_app.config["REQUIRE_HTTPS_DESTINATIONS"],
            )
        except UnsafeDestinationError as exc:
            duration_ms = int((time.monotonic() - started) * 1000)
            outcome = record_delivery_failure(
                claim,
                error_category="unsafe_destination",
                error_message=str(exc),
                duration_ms=duration_ms,
                retryable=False,
            )
            _log_finished(outcome, claim, log_extra, duration_ms, None, "unsafe_destination")
            return {"status": outcome, "reason": "unsafe_destination"}
        except DestinationResolutionError as exc:
            duration_ms = int((time.monotonic() - started) * 1000)
            outcome = record_delivery_failure(
                claim,
                error_category="dns_resolution",
                error_message=str(exc),
                duration_ms=duration_ms,
            )
            _log_finished(outcome, claim, log_extra, duration_ms, None, "dns_resolution")
            return {"status": outcome, "reason": "dns_resolution"}

        headers = {
            "User-Agent": "Webhook-Relay/1.0",
            # Stable across retries so destinations can deduplicate.
            "Idempotency-Key": f"{claim.source}:{claim.source_id}",
            "X-Webhook-Relay-Delivery": f"{claim.source}:{claim.source_id}",
            "X-Webhook-Relay-Cycle": str(claim.cycle),
            "X-Webhook-Relay-Attempt": str(claim.attempt_number),
            "X-GitHub-Delivery": claim.source_id,
        }

        try:
            response = requests.post(
                claim.destination_url,
                json=claim.payload,
                headers=headers,
                timeout=(
                    current_app.config["DELIVERY_CONNECT_TIMEOUT"],
                    current_app.config["DELIVERY_READ_TIMEOUT"],
                ),
                allow_redirects=False,
                stream=True,
            )
            response_text = _read_response_preview(response)
        except requests.exceptions.RequestException as exc:
            duration_ms = int((time.monotonic() - started) * 1000)
            category = _categorize_exception(exc)
            outcome = record_delivery_failure(
                claim,
                error_category=category,
                error_message=type(exc).__name__,
                duration_ms=duration_ms,
            )
            _log_finished(outcome, claim, log_extra, duration_ms, None, category)
            return {"status": outcome, "reason": category}
        except Exception:
            duration_ms = int((time.monotonic() - started) * 1000)
            logger.exception(
                "delivery_unexpected_error",
                extra={
                    "event": "delivery_unexpected_error",
                    **log_extra,
                    "duration_ms": duration_ms,
                },
            )
            outcome = record_delivery_failure(
                claim,
                error_category="unexpected_error",
                error_message="unexpected delivery error",
                duration_ms=duration_ms,
            )
            return {"status": outcome, "reason": "unexpected_error"}

        duration_ms = int((time.monotonic() - started) * 1000)
        if 200 <= response.status_code < 300:
            outcome = record_delivery_success(
                claim,
                status_code=response.status_code,
                response_text=response_text,
                duration_ms=duration_ms,
            )
            _log_finished(
                outcome,
                claim,
                log_extra,
                duration_ms,
                response.status_code,
                None,
            )
            return {
                "status": outcome,
                "http_status": response.status_code,
                "attempt": claim.attempt_number,
                "duration_ms": duration_ms,
            }

        outcome = record_delivery_failure(
            claim,
            error_category=f"http_{response.status_code}",
            error_message=f"destination returned HTTP {response.status_code}",
            status_code=response.status_code,
            response_text=response_text,
            duration_ms=duration_ms,
        )
        _log_finished(
            outcome,
            claim,
            log_extra,
            duration_ms,
            response.status_code,
            f"http_{response.status_code}",
        )
        return {
            "status": outcome,
            "http_status": response.status_code,
            "attempt": claim.attempt_number,
            "duration_ms": duration_ms,
        }
    except Exception:
        db.session.rollback()
        logger.exception(
            "delivery_job_failed",
            extra={"event": "delivery_job_failed", "webhook_id": incoming_webhook_id},
        )
        raise
    finally:
        db.session.remove()


def _log_finished(
    outcome: str,
    claim,
    log_extra: dict,
    duration_ms: int,
    http_status: Optional[int],
    error_category: Optional[str],
) -> None:
    logger.info(
        "delivery_finished",
        extra={
            "event": "delivery_finished",
            **log_extra,
            "duration_ms": duration_ms,
            "http_status": http_status,
            "error_category": error_category,
            "outcome": outcome,
        },
    )

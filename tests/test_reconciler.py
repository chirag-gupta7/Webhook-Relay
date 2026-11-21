import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from sqlalchemy import func, select

from app.delivery import claim_delivery, start_manual_retry
from app.extensions import db
from app.models import IncomingWebhook, ManualRetry, RetryAttempt
from app.queueing import enqueue_delivery
from app.reconciler import (
    find_due_webhook_ids,
    reconcile_deliveries,
    recover_expired_leases,
)

from .conftest import FIXED_NOW


def test_never_enqueued_webhook_is_recovered(app, make_destination, make_webhook):
    make_destination()
    make_webhook()

    with app.app_context():
        stats = reconcile_deliveries(now=FIXED_NOW)

    assert stats["due"] == 1
    assert stats["enqueued"] == 1
    assert app.extensions["delivery_queue"].count == 1


def test_duplicate_enqueues_are_deduplicated(app, make_destination, make_webhook):
    make_destination()
    webhook_id = make_webhook()

    with app.app_context():
        first = enqueue_delivery(webhook_id)
        second = enqueue_delivery(webhook_id)

    assert first is not None
    assert second is not None
    assert app.extensions["delivery_queue"].count == 1


def test_failed_attempt_is_not_due_before_backoff(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        1,
        next_retry_at=FIXED_NOW + timedelta(minutes=1),
    )

    with app.app_context():
        stats = reconcile_deliveries(now=FIXED_NOW)

    assert stats["due"] == 0
    assert app.extensions["delivery_queue"].count == 0


def test_failed_attempt_becomes_due_after_backoff(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        1,
        next_retry_at=FIXED_NOW - timedelta(seconds=1),
    )

    with app.app_context():
        stats = reconcile_deliveries(now=FIXED_NOW)

    assert stats["due"] == 1
    assert stats["enqueued"] == 1


def test_delivered_and_dead_letter_webhooks_are_not_replayed(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    delivered_id = make_webhook(source_id="delivered-1", status="delivered")
    make_attempt(delivered_id, destination_id, 1, status="delivered")
    dead_id = make_webhook(source_id="dead-1", status="dead_letter")
    make_attempt(dead_id, destination_id, 5, next_retry_at=None)

    with app.app_context():
        stats = reconcile_deliveries(now=FIXED_NOW)

    assert stats["due"] == 0
    assert app.extensions["delivery_queue"].count == 0


def test_expired_lease_is_recovered_and_retry_scheduled(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        1,
        status="processing",
        lease_expires_at=FIXED_NOW - timedelta(seconds=1),
    )

    with app.app_context():
        recovered = recover_expired_leases(now=FIXED_NOW)

    assert recovered == 1
    with app.app_context():
        attempt = db.session.execute(select(RetryAttempt)).scalar_one()
        assert attempt.status == "failed"
        assert attempt.lease_expires_at is None
        assert attempt.next_retry_at == FIXED_NOW + timedelta(seconds=60)
        assert "worker_lease_expired" in attempt.error_message
        assert db.session.get(IncomingWebhook, webhook_id).status == "active"

def test_expired_final_attempt_is_dead_lettered(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        5,
        status="processing",
        lease_expires_at=FIXED_NOW - timedelta(seconds=1),
    )

    with app.app_context():
        recovered = recover_expired_leases(now=FIXED_NOW)

    assert recovered == 1
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).status == "dead_letter"


def test_active_lease_is_not_recovered_early(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        1,
        status="processing",
        lease_expires_at=FIXED_NOW + timedelta(minutes=1),
    )

    with app.app_context():
        assert recover_expired_leases(now=FIXED_NOW) == 0
        assert find_due_webhook_ids(now=FIXED_NOW) == []


def test_inconsistent_statuses_are_repaired(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    delivered_id = make_webhook(source_id="repair-delivered")
    make_attempt(delivered_id, destination_id, 1, status="delivered")
    exhausted_id = make_webhook(source_id="repair-dead")
    make_attempt(exhausted_id, destination_id, 5, next_retry_at=None)

    with app.app_context():
        stats = reconcile_deliveries(now=FIXED_NOW)

    assert stats["repaired_webhooks"] == 2
    with app.app_context():
        assert db.session.get(IncomingWebhook, delivered_id).status == "delivered"
        assert db.session.get(IncomingWebhook, exhausted_id).status == "dead_letter"


def test_claim_refuses_sixth_attempt(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    for number in range(1, 6):
        make_attempt(
            webhook_id,
            destination_id,
            number,
            next_retry_at=FIXED_NOW if number == 5 else None,
        )

    with app.app_context():
        result = claim_delivery(webhook_id, now=FIXED_NOW)

    assert result.status == "retry_budget_exhausted"
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).status == "dead_letter"
        assert (
            db.session.execute(select(func.count(RetryAttempt.id))).scalar_one() == 5
        )


def test_manual_retry_starts_new_cycle_and_preserves_history(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook(status="dead_letter")
    for number in range(1, 6):
        make_attempt(webhook_id, destination_id, number)

    with app.app_context():
        result = start_manual_retry(webhook_id, actor="admin")

    assert result.ok is True
    assert result.cycle == 2
    with app.app_context():
        webhook = db.session.get(IncomingWebhook, webhook_id)
        assert webhook.status == "active"
        assert webhook.cycle == 2
        assert (
            db.session.execute(select(func.count(RetryAttempt.id))).scalar_one() == 5
        )
        audit = db.session.execute(select(ManualRetry)).scalar_one()
        assert audit.actor == "admin"
        assert audit.new_cycle == 2
    assert app.extensions["delivery_queue"].count == 1


def test_manual_retry_rejects_delivered_or_active_webhooks(
    app, make_destination, make_webhook
):
    make_destination()
    delivered_id = make_webhook(source_id="delivered", status="delivered")
    active_id = make_webhook(source_id="active", status="active")

    with app.app_context():
        delivered = start_manual_retry(delivered_id, actor="admin")
        active = start_manual_retry(active_id, actor="admin")

    assert delivered.ok is False
    assert "Delivered" in delivered.message
    assert active.ok is False
    assert app.extensions["delivery_queue"].count == 0


def test_manual_retry_is_atomic_under_concurrency(
    app, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook(status="dead_letter")
    make_attempt(webhook_id, destination_id, 5)
    barrier = threading.Barrier(2)

    def retry():
        with app.app_context():
            barrier.wait()
            try:
                return start_manual_retry(webhook_id, actor="admin").ok
            finally:
                db.session.remove()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = sorted(pool.map(lambda _: retry(), range(2)))

    assert results == [False, True]
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).cycle == 2
        assert (
            db.session.execute(select(func.count(ManualRetry.id))).scalar_one() == 1
        )

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest
import requests
from sqlalchemy import select

from app.delivery import claim_delivery
from app.extensions import db
from app.jobs import deliver_webhook
from app.models import IncomingWebhook, RetryAttempt

from .conftest import json_body, signed_headers


class FakeResponse:
    def __init__(self, status_code=200, text="ok"):
        self.status_code = status_code
        self.text = text
        self.encoding = "utf-8"
        self.closed = False

    def iter_content(self, chunk_size=256):
        data = self.text.encode("utf-8")
        for index in range(0, len(data), chunk_size):
            yield data[index : index + chunk_size]

    def close(self):
        self.closed = True


def _configure_post(monkeypatch, response=None, error=None):
    calls = []

    def fake_post(url, **kwargs):
        calls.append({"url": url, **kwargs})
        if error is not None:
            raise error
        return response

    monkeypatch.setattr("app.jobs.requests.post", fake_post)
    return calls


def _webhook(app, webhook_id):
    with app.app_context():
        return db.session.get(IncomingWebhook, webhook_id)


def _attempts(app, webhook_id):
    with app.app_context():
        return list(
            db.session.execute(
                select(RetryAttempt)
                .where(RetryAttempt.incoming_webhook_id == webhook_id)
                .order_by(RetryAttempt.attempt_number)
            ).scalars()
        )


@pytest.mark.parametrize("status_code", [200, 201, 204])
def test_2xx_response_marks_webhook_delivered(
    app, make_destination, make_webhook, monkeypatch, status_code
):
    make_destination()
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(status_code, "created"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "delivered"
    webhook = _webhook(app, webhook_id)
    assert webhook.status == "delivered"
    attempts = _attempts(app, webhook_id)
    assert len(attempts) == 1
    attempt = attempts[0]
    assert attempt.status == "delivered"
    assert attempt.response_code == status_code
    assert attempt.next_retry_at is None
    assert attempt.lease_expires_at is None
    assert attempt.duration_ms is not None

    assert len(calls) == 1
    call = calls[0]
    assert call["timeout"] == (5, 10)
    assert call["allow_redirects"] is False
    assert call["json"] == {"zen": "keep it simple"}
    assert call["headers"]["Idempotency-Key"] == "github:delivery-1"
    assert call["headers"]["X-Webhook-Relay-Delivery"] == "github:delivery-1"
    assert call["headers"]["X-Webhook-Relay-Attempt"] == "1"


@pytest.mark.parametrize("status_code", [400, 429, 500])
def test_non_2xx_response_fails_and_schedules_retry(
    app, make_destination, make_webhook, monkeypatch, fixed_now, status_code
):
    make_destination()
    webhook_id = make_webhook()
    _configure_post(monkeypatch, FakeResponse(status_code, "upstream says no"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "retry_scheduled"
    assert _webhook(app, webhook_id).status == "active"
    attempt = _attempts(app, webhook_id)[0]
    assert attempt.status == "failed"
    assert attempt.response_code == status_code
    assert attempt.next_retry_at == fixed_now + timedelta(seconds=60)
    assert "http_" in attempt.error_message
    assert attempt.response_message == "upstream says no"


def test_connection_error_fails_without_leaking_details(
    app, make_destination, make_webhook, monkeypatch
):
    make_destination(secret="inbound-super-secret")
    webhook_id = make_webhook(payload={"token": "payload-secret"})
    _configure_post(
        monkeypatch, error=requests.exceptions.ConnectionError("secret detail")
    )

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "retry_scheduled"
    attempt = _attempts(app, webhook_id)[0]
    assert attempt.status == "failed"
    assert attempt.response_code is None
    assert "connection_error" in attempt.error_message
    assert "secret detail" not in attempt.error_message
    assert "inbound-super-secret" not in (attempt.error_message or "")
    assert "payload-secret" not in (attempt.response_message or "")


def test_timeout_fails_and_schedules_retry(
    app, make_destination, make_webhook, monkeypatch, fixed_now
):
    make_destination()
    webhook_id = make_webhook()
    _configure_post(monkeypatch, error=requests.exceptions.ReadTimeout("timed out"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "retry_scheduled"
    attempt = _attempts(app, webhook_id)[0]
    assert "timeout" in attempt.error_message
    assert attempt.next_retry_at == fixed_now + timedelta(seconds=60)


def test_already_delivered_webhook_is_not_redelivered(
    app, make_destination, make_webhook, monkeypatch
):
    make_destination()
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(200, "ok"))

    with app.app_context():
        assert deliver_webhook(webhook_id)["status"] == "delivered"
        second = deliver_webhook(webhook_id)

    assert second["status"] == "skipped"
    assert second["reason"] == "webhook_delivered"
    assert len(calls) == 1
    assert len(_attempts(app, webhook_id)) == 1


def test_duplicate_workers_cannot_claim_the_same_attempt(
    app, make_destination, make_webhook
):
    make_destination()
    webhook_id = make_webhook()
    barrier = threading.Barrier(2)

    def claim():
        with app.app_context():
            barrier.wait()
            try:
                return claim_delivery(webhook_id).status
            finally:
                db.session.remove()

    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = sorted(pool.map(lambda _: claim(), range(2)))

    assert statuses == ["already_processing", "claimed"]
    assert len(_attempts(app, webhook_id)) == 1


def test_missing_destination_dead_letters_without_http(
    app, make_webhook, monkeypatch
):
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(200, "ok"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result == {"status": "skipped", "reason": "destination_unavailable"}
    assert _webhook(app, webhook_id).status == "dead_letter"
    assert len(calls) == 0
    assert len(_attempts(app, webhook_id)) == 0


def test_disabled_destination_dead_letters_and_records_attempt(
    app, make_destination, make_webhook, monkeypatch
):
    make_destination(is_active=False)
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(200, "ok"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["reason"] == "destination_unavailable"
    assert _webhook(app, webhook_id).status == "dead_letter"
    assert len(calls) == 0
    attempt = _attempts(app, webhook_id)[0]
    assert attempt.status == "failed"
    assert "destination_unavailable" in attempt.error_message


def test_fifth_failure_dead_letters_and_no_sixth_attempt(
    app, make_destination, make_webhook, make_attempt, monkeypatch, fixed_now
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    for number in range(1, 5):
        make_attempt(
            webhook_id,
            destination_id,
            number,
            next_retry_at=fixed_now,
        )
    calls = _configure_post(monkeypatch, FakeResponse(500, "still failing"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "dead_lettered"
    attempts = _attempts(app, webhook_id)
    assert len(attempts) == 5
    assert attempts[-1].attempt_number == 5
    assert attempts[-1].next_retry_at is None
    assert _webhook(app, webhook_id).status == "dead_letter"

    with app.app_context():
        again = deliver_webhook(webhook_id)
    assert again["status"] == "skipped"
    assert len(_attempts(app, webhook_id)) == 5
    assert len(calls) == 1


def test_retry_after_due_failure_uses_next_attempt_number(
    app, make_destination, make_webhook, make_attempt, monkeypatch, fixed_now
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(webhook_id, destination_id, 1, next_retry_at=fixed_now)
    _configure_post(monkeypatch, FakeResponse(201, "ok"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "delivered"
    attempts = _attempts(app, webhook_id)
    assert [attempt.attempt_number for attempt in attempts] == [1, 2]
    assert attempts[1].status == "delivered"


def test_failure_is_not_retried_before_backoff(
    app, make_destination, make_webhook, make_attempt, monkeypatch, fixed_now
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(
        webhook_id,
        destination_id,
        1,
        next_retry_at=fixed_now + timedelta(minutes=5),
    )
    calls = _configure_post(monkeypatch, FakeResponse(200, "too early"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result == {"status": "skipped", "reason": "not_due"}
    assert len(calls) == 0
    assert len(_attempts(app, webhook_id)) == 1


def test_success_after_failed_attempts_marks_delivered(
    app, make_destination, make_webhook, make_attempt, monkeypatch, fixed_now
):
    destination_id = make_destination()
    webhook_id = make_webhook()
    make_attempt(webhook_id, destination_id, 1, next_retry_at=fixed_now)
    make_attempt(webhook_id, destination_id, 2, next_retry_at=fixed_now)
    _configure_post(monkeypatch, FakeResponse(200, "recovered"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "delivered"
    assert _webhook(app, webhook_id).status == "delivered"
    attempts = _attempts(app, webhook_id)
    assert attempts[-1].attempt_number == 3
    assert all(attempt.next_retry_at is None for attempt in attempts[-1:])


def test_redirect_is_not_followed_and_counts_as_failure(
    app, make_destination, make_webhook, monkeypatch, fixed_now
):
    make_destination()
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(302, "moved"))

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "retry_scheduled"
    assert calls[0]["allow_redirects"] is False
    attempt = _attempts(app, webhook_id)[0]
    assert attempt.response_code == 302
    assert "http_302" in attempt.error_message
    assert attempt.next_retry_at == fixed_now + timedelta(seconds=60)


def test_ssrf_destination_is_blocked_and_dead_lettered(
    app, make_destination, make_webhook, monkeypatch
):
    make_destination(url="https://127.0.0.1/internal")
    webhook_id = make_webhook()
    calls = _configure_post(monkeypatch, FakeResponse(200, "should not happen"))
    monkeypatch.setitem(app.config, "ALLOW_PRIVATE_DESTINATIONS", False)
    monkeypatch.setitem(app.config, "REQUIRE_HTTPS_DESTINATIONS", True)

    with app.app_context():
        result = deliver_webhook(webhook_id)

    assert result["status"] == "dead_lettered"
    assert result["reason"] == "unsafe_destination"
    assert _webhook(app, webhook_id).status == "dead_letter"
    assert len(calls) == 0
    attempt = _attempts(app, webhook_id)[0]
    assert "unsafe_destination" in attempt.error_message


def test_long_response_body_is_truncated(
    app, make_destination, make_webhook, monkeypatch
):
    make_destination()
    webhook_id = make_webhook()
    _configure_post(monkeypatch, FakeResponse(500, "x" * 5000))

    with app.app_context():
        deliver_webhook(webhook_id)

    attempt = _attempts(app, webhook_id)[0]
    assert len(attempt.response_message) == 500


def test_serialized_rq_job_can_be_performed(
    app, client, make_destination, monkeypatch
):
    from rq.utils import import_attribute

    make_destination()
    body = json_body()
    response = client.post(
        "/webhooks/github",
        data=body,
        headers=signed_headers("inbound-secret", body, "delivery-queue"),
    )
    assert response.status_code == 202

    calls = _configure_post(monkeypatch, FakeResponse(200, "ok"))
    job = app.extensions["delivery_queue"].jobs[0]
    function = import_attribute(job.func_name)
    with app.app_context():
        result = function(*job.args)

    assert result["status"] == "delivered"
    assert len(calls) == 1
    with app.app_context():
        webhook = db.session.execute(select(IncomingWebhook)).scalar_one()
        assert webhook.status == "delivered"


def test_no_secret_or_payload_in_logs(
    app, make_destination, make_webhook, monkeypatch, caplog
):
    make_destination(secret="inbound-log-secret")
    webhook_id = make_webhook(payload={"private": "payload-log-secret"})
    _configure_post(monkeypatch, FakeResponse(500, "error body"))

    with caplog.at_level("DEBUG"):
        with app.app_context():
            deliver_webhook(webhook_id)

    assert "inbound-log-secret" not in caplog.text
    assert "payload-log-secret" not in caplog.text

from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import func, select

from app.extensions import db
from app.models import IncomingWebhook, RetryAttempt

from .conftest import json_body, signed_headers


def _post(client, body, headers, source="github"):
    return client.post(f"/webhooks/{source}", data=body, headers=headers)


def test_valid_webhook_is_persisted_and_enqueued(app, client, make_destination):
    make_destination()
    body = json_body({"ref": "refs/heads/main"})
    response = _post(client, body, signed_headers("inbound-secret", body, "delivery-1"))

    assert response.status_code == 202
    assert response.get_json()["queued"] is True

    with app.app_context():
        webhook = db.session.execute(select(IncomingWebhook)).scalar_one()
        assert webhook.status == "active"
        assert webhook.cycle == 1
        assert webhook.payload == {"ref": "refs/heads/main"}

    queue = app.extensions["delivery_queue"]
    assert queue.count == 1
    job = queue.jobs[0]
    assert job.func_name == "app.jobs.deliver_webhook"
    assert job.args[0] == 1


def test_invalid_signature_is_rejected_without_persisting(app, client, make_destination):
    make_destination()
    body = json_body()
    headers = signed_headers("inbound-secret", body, "delivery-1")
    headers["X-Hub-Signature-256"] = "sha256=" + "0" * 64

    response = _post(client, body, headers)

    assert response.status_code == 401
    with app.app_context():
        assert db.session.execute(select(func.count(IncomingWebhook.id))).scalar_one() == 0
    assert app.extensions["delivery_queue"].count == 0


def test_missing_signature_is_rejected(client, make_destination):
    make_destination()
    body = json_body()
    response = _post(
        client,
        body,
        {"X-GitHub-Delivery": "delivery-1", "Content-Type": "application/json"},
    )
    assert response.status_code == 401


def test_malformed_signature_is_rejected(client, make_destination):
    make_destination()
    body = json_body()
    response = _post(
        client,
        body,
        {
            "X-Hub-Signature-256": "sha1=deadbeef",
            "X-GitHub-Delivery": "delivery-1",
        },
    )
    assert response.status_code == 401


def test_unknown_source_is_rejected(client):
    body = json_body()
    response = _post(
        client, body, signed_headers("inbound-secret", body), source="unknown"
    )
    assert response.status_code == 404


def test_inactive_destination_is_rejected(client, make_destination):
    make_destination(is_active=False)
    body = json_body()
    response = _post(client, body, signed_headers("inbound-secret", body))
    assert response.status_code == 404


def test_missing_delivery_id_is_rejected(client, make_destination):
    make_destination()
    body = json_body()
    headers = signed_headers("inbound-secret", body)
    headers.pop("X-GitHub-Delivery")
    assert _post(client, body, headers).status_code == 400


def test_overlong_delivery_id_is_rejected(client, make_destination):
    make_destination()
    body = json_body()
    headers = signed_headers("inbound-secret", body, "x" * 256)
    assert _post(client, body, headers).status_code == 400


def test_invalid_json_is_rejected_after_signature_verification(
    client, make_destination
):
    make_destination()
    body = b"{not-json"
    response = _post(client, body, signed_headers("inbound-secret", body))
    assert response.status_code == 400


def test_non_object_json_is_rejected(client, make_destination):
    make_destination()
    body = b"[1, 2, 3]"
    response = _post(client, body, signed_headers("inbound-secret", body))
    assert response.status_code == 400


def test_duplicate_delivery_is_idempotent(app, client, make_destination):
    make_destination()
    body = json_body()
    headers = signed_headers("inbound-secret", body, "delivery-1")

    first = _post(client, body, headers)
    second = _post(client, body, headers)

    assert first.status_code == 202
    assert second.status_code == 200
    assert second.get_json()["status"] == "duplicate"

    with app.app_context():
        assert db.session.execute(select(func.count(IncomingWebhook.id))).scalar_one() == 1
    assert app.extensions["delivery_queue"].count == 1


def test_concurrent_duplicate_deliveries_create_one_row(
    app, client, make_destination
):
    make_destination()
    body = json_body()
    headers = signed_headers("inbound-secret", body, "same-delivery")

    def send():
        with app.test_client() as thread_client:
            response = _post(thread_client, body, headers)
            return response.status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = sorted(pool.map(lambda _: send(), range(2)))

    assert statuses == [200, 202]
    with app.app_context():
        assert db.session.execute(select(func.count(IncomingWebhook.id))).scalar_one() == 1
    assert app.extensions["delivery_queue"].count == 1


def test_enqueue_failure_after_commit_is_recoverable(
    app, client, make_destination, monkeypatch
):
    make_destination()
    body = json_body()

    queue = app.extensions["delivery_queue"]
    original_enqueue = queue.enqueue

    def fail_enqueue(*args, **kwargs):
        raise ConnectionError("redis unavailable")

    monkeypatch.setattr(queue, "enqueue", fail_enqueue)

    response = _post(client, body, signed_headers("inbound-secret", body))

    assert response.status_code == 202
    assert response.get_json()["queued"] is False
    with app.app_context():
        assert db.session.execute(select(func.count(IncomingWebhook.id))).scalar_one() == 1

    from app.reconciler import reconcile_deliveries

    monkeypatch.setattr(queue, "enqueue", original_enqueue)
    with app.app_context():
        stats = reconcile_deliveries()
    assert stats["due"] == 1
    assert stats["enqueued"] == 1
    assert app.extensions["delivery_queue"].count == 1


def test_rate_limit_per_source(app, client, make_destination, monkeypatch):
    make_destination()
    monkeypatch.setitem(app.config, "WEBHOOK_RATE_LIMIT_PER_MINUTE", 1)

    body = json_body()
    first = _post(client, body, signed_headers("inbound-secret", body, "delivery-1"))
    second = _post(client, body, signed_headers("inbound-secret", body, "delivery-2"))

    assert first.status_code == 202
    assert second.status_code == 429
    assert second.headers["Retry-After"] == "60"


def test_invalid_signature_does_not_consume_rate_limit(
    app, client, make_destination, monkeypatch
):
    make_destination()
    monkeypatch.setitem(app.config, "WEBHOOK_RATE_LIMIT_PER_MINUTE", 1)
    body = json_body()
    bad_headers = signed_headers("inbound-secret", body, "bad-1")
    bad_headers["X-Hub-Signature-256"] = "sha256=" + "0" * 64

    assert _post(client, body, bad_headers).status_code == 401
    valid = _post(client, body, signed_headers("inbound-secret", body, "delivery-1"))
    assert valid.status_code == 202


def test_accepted_payload_has_no_attempt_before_worker_runs(
    app, client, make_destination
):
    make_destination()
    body = json_body()
    response = _post(client, body, signed_headers("inbound-secret", body))
    assert response.status_code == 202
    with app.app_context():
        assert db.session.execute(select(func.count(RetryAttempt.id))).scalar_one() == 0

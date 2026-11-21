import json
import os
from datetime import datetime, timezone

import fakeredis
import pytest
from rq import Queue
from sqlalchemy import text
from sqlalchemy.engine import make_url
from werkzeug.security import generate_password_hash

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql://admin:1234@localhost:5432/webhook_relay_test",
)
if "test" not in (make_url(TEST_DATABASE_URL).database or "").lower():
    raise RuntimeError(
        "Refusing to run destructive test fixtures against a database whose "
        "name does not contain 'test'."
    )
FIXED_NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
ADMIN_PASSWORD = "test-password"


@pytest.fixture(scope="session")
def app():
    from app import create_app
    from app.extensions import db

    application = create_app(
        "testing",
        overrides={
            "SQLALCHEMY_DATABASE_URI": TEST_DATABASE_URL,
            "SECRET_KEY": "test-secret-key",
            "ADMIN_USERNAME": "admin",
            "ADMIN_PASSWORD_HASH": generate_password_hash(ADMIN_PASSWORD),
        },
    )
    with application.app_context():
        try:
            db.session.execute(text("SELECT 1"))
            db.session.execute(text("DROP SCHEMA public CASCADE"))
            db.session.execute(text("CREATE SCHEMA public"))
            db.session.commit()
            db.create_all()
        except Exception as exc:  # pragma: no cover - operator setup failure
            raise RuntimeError(
                "PostgreSQL is required for the test suite. "
                f"Set TEST_DATABASE_URL (currently {TEST_DATABASE_URL!r}) "
                "and ensure the server is running."
            ) from exc
    yield application


@pytest.fixture(autouse=True)
def clean_state(app):
    from app.extensions import db

    with app.app_context():
        db.session.execute(
            text(
                "TRUNCATE TABLE manual_retry, retry_attempt, "
                "incoming_webhooks, destination RESTART IDENTITY CASCADE"
            )
        )
        db.session.commit()

    fake_redis = fakeredis.FakeRedis()
    app.extensions["redis"] = fake_redis
    app.extensions["delivery_queue"] = Queue(
        "test", connection=fake_redis, default_timeout=60
    )
    yield
    with app.app_context():
        db.session.remove()


@pytest.fixture
def client(app):
    return app.test_client()


@pytest.fixture
def fixed_now(monkeypatch):
    monkeypatch.setattr("app.delivery.utcnow", lambda: FIXED_NOW)
    monkeypatch.setattr("app.reconciler.utcnow", lambda: FIXED_NOW)
    return FIXED_NOW


@pytest.fixture
def make_destination(app):
    def _make(
        source="github",
        url="http://127.0.0.1:9000/hook",
        secret="inbound-secret",
        is_active=True,
    ):
        from app.extensions import db
        from app.models import Destination

        with app.app_context():
            destination = Destination(
                source=source,
                url=url,
                secret_token=secret,
                is_active=is_active,
            )
            db.session.add(destination)
            db.session.commit()
            return destination.id

    return _make


@pytest.fixture
def make_webhook(app):
    def _make(
        source="github",
        source_id="delivery-1",
        payload=None,
        status="active",
        cycle=1,
    ):
        from app.extensions import db
        from app.models import IncomingWebhook

        with app.app_context():
            webhook = IncomingWebhook(
                source=source,
                source_id=source_id,
                payload=payload if payload is not None else {"zen": "keep it simple"},
                status=status,
                cycle=cycle,
            )
            db.session.add(webhook)
            db.session.commit()
            return webhook.id

    return _make


@pytest.fixture
def make_attempt(app):
    def _make(
        webhook_id,
        destination_id,
        attempt_number,
        status="failed",
        cycle=1,
        next_retry_at=None,
        lease_expires_at=None,
        response_code=None,
        error_message=None,
        duration_ms=100,
    ):
        from app.extensions import db
        from app.models import RetryAttempt

        with app.app_context():
            attempt = RetryAttempt(
                incoming_webhook_id=webhook_id,
                destination_id=destination_id,
                cycle=cycle,
                attempt_number=attempt_number,
                status=status,
                next_retry_at=next_retry_at,
                lease_expires_at=lease_expires_at,
                response_code=response_code,
                error_message=error_message,
                attempted_at=FIXED_NOW,
                duration_ms=duration_ms,
            )
            db.session.add(attempt)
            db.session.commit()
            return attempt.id

    return _make


@pytest.fixture
def auth_client(client):
    with client.session_transaction() as session:
        session["user"] = "admin"
        session["_csrf_token"] = "test-csrf-token"
    return client


def signed_headers(secret, body, delivery_id="delivery-1"):
    from app.security import sign_body

    return {
        "X-Hub-Signature-256": sign_body(secret, body),
        "X-GitHub-Delivery": delivery_id,
        "Content-Type": "application/json",
    }


def json_body(payload=None):
    return json.dumps(payload or {"zen": "keep it simple"}).encode()

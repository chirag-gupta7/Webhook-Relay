import re

import pytest
from sqlalchemy import func, select

from app.extensions import db
from app.models import IncomingWebhook, ManualRetry, RetryAttempt

from .conftest import ADMIN_PASSWORD


def _login_csrf(client):
    html = client.get("/login").get_data(as_text=True)
    match = re.search(r'name="csrf_token" value="([^"]+)"', html)
    assert match, "login page must render a CSRF token"
    return match.group(1)


def _login(client, password=ADMIN_PASSWORD):
    token = _login_csrf(client)
    return client.post(
        "/login",
        data={"username": "admin", "password": password, "csrf_token": token},
    )


def test_dashboard_requires_authentication(client):
    response = client.get("/dashboard/")
    assert response.status_code == 302
    assert "/login" in response.headers["Location"]


def test_login_rejects_bad_credentials(client):
    response = _login(client, password="wrong")
    assert response.status_code == 200
    assert b"Invalid username or password" in response.data
    with client.session_transaction() as session:
        assert "user" not in session


def test_login_succeeds_and_dashboard_is_rendered(app, client):
    response = _login(client)
    assert response.status_code == 302
    assert "/dashboard" in response.headers["Location"]

    dashboard = client.get("/dashboard/")
    assert dashboard.status_code == 200
    assert b"Delivery overview" in dashboard.data


def test_logout_requires_csrf_and_clears_session(auth_client):
    response = auth_client.post(
        "/logout", data={"csrf_token": "test-csrf-token"}
    )
    assert response.status_code == 302
    with auth_client.session_transaction() as session:
        assert "user" not in session
    assert auth_client.get("/dashboard/").status_code == 302


def test_pagination_and_filtering(app, auth_client, make_webhook, make_destination):
    make_destination()
    for index in range(25):
        status = "delivered" if index % 5 == 0 else "active"
        make_webhook(source_id=f"page-delivery-{index:02d}", status=status)

    first = auth_client.get("/dashboard/webhooks")
    assert first.status_code == 200
    assert b"Page 1 of 2" in first.data
    assert b"page-delivery-24" in first.data

    second = auth_client.get("/dashboard/webhooks?page=2")
    assert b"Page 2 of 2" in second.data
    assert b"page-delivery-00" in second.data

    filtered = auth_client.get("/dashboard/webhooks?status=delivered")
    assert b"page-delivery-00" in filtered.data
    assert b"page-delivery-01" not in filtered.data


def test_detail_renders_attempt_history_without_secrets(
    app,
    auth_client,
    make_destination,
    make_webhook,
    make_attempt,
):
    destination_id = make_destination(
        url="http://127.0.0.1:9000/hook?token=destination-secret"
    )
    webhook_id = make_webhook(payload={"private": "payload-secret-value"})
    make_attempt(
        webhook_id,
        destination_id,
        1,
        status="failed",
        response_code=500,
        error_message="http_500: upstream rejected",
    )

    response = auth_client.get(f"/dashboard/webhooks/{webhook_id}")
    html = response.get_data(as_text=True)

    assert response.status_code == 200
    assert "inbound-secret" not in html
    assert "destination-secret" not in html
    assert "payload-secret-value" not in html
    assert "http_500" in html
    assert "Cycle 1" in html


def test_manual_retry_from_dead_letters_page(
    app, auth_client, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    webhook_id = make_webhook(status="dead_letter")
    for number in range(1, 6):
        make_attempt(webhook_id, destination_id, number)

    dead_letters = auth_client.get("/dashboard/dead-letters")
    assert b"dead letter" in dead_letters.data.lower()
    assert b"delivery-1" in dead_letters.data

    response = auth_client.post(
        f"/dashboard/webhooks/{webhook_id}/retry",
        data={"csrf_token": "test-csrf-token"},
        follow_redirects=True,
    )
    assert response.status_code == 200
    assert b"Manual retry started as cycle 2" in response.data

    with app.app_context():
        webhook = db.session.get(IncomingWebhook, webhook_id)
        assert webhook.status == "active"
        assert webhook.cycle == 2
        assert (
            db.session.execute(select(func.count(RetryAttempt.id))).scalar_one() == 5
        )
        assert (
            db.session.execute(select(func.count(ManualRetry.id))).scalar_one() == 1
        )
    assert app.extensions["delivery_queue"].count == 1


def test_delivered_webhook_retry_is_rejected(
    app, auth_client, make_destination, make_webhook
):
    make_destination()
    webhook_id = make_webhook(status="delivered")

    response = auth_client.post(
        f"/dashboard/webhooks/{webhook_id}/retry",
        data={"csrf_token": "test-csrf-token"},
        follow_redirects=True,
    )
    assert b"Delivered webhooks cannot be retried" in response.data
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).status == "delivered"
        assert (
            db.session.execute(select(func.count(ManualRetry.id))).scalar_one() == 0
        )


def test_retry_post_without_csrf_is_rejected(app, client, make_webhook):
    webhook_id = make_webhook(status="dead_letter")
    with client.session_transaction() as session:
        session["user"] = "admin"
        session["_csrf_token"] = "expected"

    response = client.post(f"/dashboard/webhooks/{webhook_id}/retry", data={})
    assert response.status_code == 400
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).status == "dead_letter"


def test_unauthenticated_retry_cannot_change_state(app, client, make_webhook):
    webhook_id = make_webhook(status="dead_letter")
    response = client.post(
        f"/dashboard/webhooks/{webhook_id}/retry",
        data={"csrf_token": "anything"},
    )
    assert response.status_code == 302
    with app.app_context():
        assert db.session.get(IncomingWebhook, webhook_id).status == "dead_letter"


def test_production_config_requires_secure_settings(monkeypatch):
    from werkzeug.security import generate_password_hash

    from app import create_app

    secure_app = create_app(
        "production",
        overrides={
            "SECRET_KEY": "production-secret",
            "ADMIN_PASSWORD_HASH": generate_password_hash("password"),
            "SQLALCHEMY_DATABASE_URI": "postgresql://unused:unused@localhost:5432/unused",
        },
    )
    assert secure_app.config["SESSION_COOKIE_SECURE"] is True
    assert secure_app.config["ALLOW_PRIVATE_DESTINATIONS"] is False

    with pytest.raises(RuntimeError):
        create_app(
            "production",
            overrides={
                "SECRET_KEY": "",
                "ADMIN_PASSWORD_HASH": generate_password_hash("password"),
            },
        )

    with pytest.raises(RuntimeError):
        create_app(
            "production",
            overrides={
                "SECRET_KEY": "production-secret",
                "ADMIN_PASSWORD_HASH": generate_password_hash("password"),
                "SESSION_COOKIE_SECURE": False,
            },
        )

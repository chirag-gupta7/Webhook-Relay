from app.ratelimit import check_rate_limit


class BrokenRedis:
    def incr(self, key):
        raise ConnectionError("redis down")


def test_health_endpoints_are_public(app, client):
    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200


def test_readiness_reports_redis_failure(app, client):
    app.extensions["redis"] = None
    response = client.get("/readyz")
    assert response.status_code == 503
    assert response.get_json()["checks"]["redis"] == "unavailable"


def test_metrics_expose_counts_without_payloads(
    app, client, make_destination, make_webhook, make_attempt
):
    destination_id = make_destination()
    delivered_id = make_webhook(source_id="metric-delivered", status="delivered")
    make_attempt(delivered_id, destination_id, 1, status="delivered", response_code=200)
    dead_id = make_webhook(source_id="metric-dead", status="dead_letter")
    make_attempt(dead_id, destination_id, 5, error_message="http_500")

    response = client.get("/metrics")
    body = response.get_data(as_text=True)

    assert response.status_code == 200
    assert 'webhook_relay_webhooks_total{status="delivered"} 1' in body
    assert 'webhook_relay_webhooks_total{status="dead_letter"} 1' in body
    assert 'webhook_relay_attempts_total{status="delivered"} 1' in body
    assert "webhook_relay_delivery_duration_ms_count 2" in body
    assert "metric-dead" not in body
    assert "inbound-secret" not in body


def test_rate_limit_counts_requests():
    import fakeredis

    redis_conn = fakeredis.FakeRedis()
    assert check_rate_limit(redis_conn, "source:github", 2, 60) is True
    assert check_rate_limit(redis_conn, "source:github", 2, 60) is True
    assert check_rate_limit(redis_conn, "source:github", 2, 60) is False
    assert check_rate_limit(redis_conn, "source:other", 2, 60) is True


def test_rate_limit_fails_open_when_redis_is_down():
    assert check_rate_limit(BrokenRedis(), "source:github", 1, 60) is True

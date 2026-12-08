import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from fin_pulse.api.dedup import IdempotencyGuard
from fin_pulse.api.deps import get_guard, get_producer
from fin_pulse.api.main import app


@pytest.fixture
def client(redis, producer):
    # TestClient used without `with` skips the lifespan, so no real Kafka or Redis.
    app.dependency_overrides[get_producer] = lambda: producer
    app.dependency_overrides[get_guard] = lambda: IdempotencyGuard(redis)
    yield TestClient(app)
    app.dependency_overrides.clear()


def deposit(event_id="evt_00000001", **payload):
    p = {"account_id": "acc_00001", "amount": 1000, "currency": "IRR"}
    p.update(payload)
    return {
        "event_id": event_id,
        "type": "deposit.requested",
        "timestamp": "2026-11-12T10:00:00Z",
        "payload": p,
    }


def test_healthz(client):
    assert client.get("/healthz").json() == {"status": "ok"}


def test_valid_event_is_accepted_and_keyed_by_account(client, producer):
    response = client.post("/events", json=deposit())
    assert response.status_code == 202
    assert response.json() == {"event_id": "evt_00000001", "status": "accepted"}
    topic, key, body = producer.sent[0]
    assert (topic, key) == ("fin.events", b"acc_00001")
    assert body["event_id"] == "evt_00000001"


def test_duplicate_event_is_published_once(client, producer):
    assert client.post("/events", json=deposit()).status_code == 202
    response = client.post("/events", json=deposit())
    assert response.status_code == 200
    assert response.json()["status"] == "duplicate"
    assert len(producer.sent) == 1


@pytest.mark.parametrize("amount", [-5, 10.5])
def test_invalid_event_is_rejected_and_not_published(client, producer, amount):
    assert client.post("/events", json=deposit(amount=amount)).status_code == 422
    assert producer.sent == []


def test_kafka_failure_returns_503_and_releases_the_claim(client, redis, producer):
    producer.fail = True
    response = client.post("/events", json=deposit())
    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"
    assert redis.keys == set()
    # The claim was released, so the client's retry is not mistaken for a duplicate.
    producer.fail = False
    assert client.post("/events", json=deposit()).status_code == 202


def test_redis_outage_does_not_stop_ingestion(client, redis, producer):
    redis.down = True
    assert client.post("/events", json=deposit()).status_code == 202
    assert len(producer.sent) == 1


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def ingested(outcome):
    return sample(
        "fin_pulse_ingest_total", event_type="deposit.requested", outcome=outcome
    )


def http_count(route, status):
    return sample(
        "fin_pulse_http_request_duration_seconds_count",
        route=route,
        method="POST",
        status=status,
    )


def test_ingest_outcomes_are_counted(client):
    accepted, duplicate = ingested("accepted"), ingested("duplicate")
    client.post("/events", json=deposit())
    client.post("/events", json=deposit())
    assert ingested("accepted") - accepted == 1
    assert ingested("duplicate") - duplicate == 1


def test_queue_failure_is_counted_as_unavailable(client, producer):
    unavailable = ingested("unavailable")
    producer.fail = True
    client.post("/events", json=deposit())
    assert ingested("unavailable") - unavailable == 1


def test_http_duration_is_recorded_per_route_template_and_status(client):
    ok, invalid = http_count("/events", "202"), http_count("/events", "422")
    client.post("/events", json=deposit())
    client.post("/events", json=deposit(amount=-5))
    assert http_count("/events", "202") - ok == 1
    assert http_count("/events", "422") - invalid == 1


def test_metrics_endpoint_exposes_prometheus_text(client):
    client.get("/healthz")
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "fin_pulse_http_request_duration_seconds_bucket" in response.text
    assert 'route="/healthz"' in response.text

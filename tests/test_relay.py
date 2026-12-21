import hashlib
import hmac
from contextlib import closing

import httpx
import pytest
from fastapi.testclient import TestClient

from hookrelay import store, worker
from hookrelay.app import create_app

SOURCES = {
    "shop": {
        "secret": "s3cret",
        "signature_header": "X-Signature",
        "destinations": ["http://a.test/hook", "http://b.test/hook"],
    }
}


def sign(body, secret="s3cret"):
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "relay.db")


@pytest.fixture
def client(db_path):
    return TestClient(create_app(SOURCES, db_path))


@pytest.fixture
def db(db_path, client):
    with closing(store.connect(db_path)) as db:
        yield db


def post_event(client, body=b'{"order": 1}'):
    return client.post(
        "/in/shop",
        content=body,
        headers={"X-Signature": sign(body), "content-type": "application/json"},
    )


def http(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_signed_event_queues_a_delivery_per_destination(client):
    r = post_event(client)
    assert r.status_code == 202

    rows = client.get("/deliveries").json()
    assert sorted(d["url"] for d in rows) == ["http://a.test/hook", "http://b.test/hook"]
    assert {d["status"] for d in rows} == {"pending"}


def test_bad_signature_is_rejected(client):
    body = b'{"order": 1}'
    r = client.post("/in/shop", content=body, headers={"X-Signature": sign(body, "wrong")})
    assert r.status_code == 401
    assert client.get("/deliveries").json() == []


def test_unknown_source(client):
    assert client.post("/in/nope", content=b"{}").status_code == 404


def test_worker_delivers_body_and_headers(client, db):
    post_event(client)
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200)

    assert worker.run_once(db, http(handler)) == 2
    assert [r.content for r in seen] == [b'{"order": 1}'] * 2
    assert seen[0].headers["content-type"] == "application/json"
    assert seen[0].headers["x-hookrelay-attempt"] == "1"
    assert {d["status"] for d in store.list_deliveries(db)} == {"delivered"}


def test_failed_delivery_is_retried_later(client, db):
    post_event(client)

    def handler(request):
        return httpx.Response(503 if request.url.host == "a.test" else 200)

    worker.run_once(db, http(handler))

    rows = {d["url"]: d for d in store.list_deliveries(db)}
    failed = rows["http://a.test/hook"]
    assert failed["status"] == "pending"
    assert failed["attempts"] == 1
    assert "503" in failed["last_error"]
    assert rows["http://b.test/hook"]["status"] == "delivered"

    # not due yet, so nothing to do
    assert worker.run_once(db, http(handler)) == 0


def test_gives_up_after_max_attempts(client, db, monkeypatch):
    monkeypatch.setattr(worker, "backoff", lambda attempts: -1)
    post_event(client)

    def handler(request):
        raise httpx.ConnectError("refused")

    for _ in range(worker.MAX_ATTEMPTS):
        worker.run_once(db, http(handler))

    rows = store.list_deliveries(db)
    assert {d["status"] for d in rows} == {"failed"}
    assert {d["attempts"] for d in rows} == {worker.MAX_ATTEMPTS}
    assert worker.run_once(db, http(handler)) == 0


def test_manual_retry_requeues_failed_delivery(client, db, monkeypatch):
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 1)
    post_event(client)
    worker.run_once(db, http(lambda request: httpx.Response(500)))

    failed = client.get("/deliveries", params={"status": "failed"}).json()
    assert len(failed) == 2

    assert client.post(f"/deliveries/{failed[0]['id']}/retry").status_code == 200
    assert client.post(f"/deliveries/{failed[0]['id']}/retry").status_code == 404
    assert worker.run_once(db, http(lambda request: httpx.Response(200))) == 1


def test_claimed_deliveries_are_not_handed_out_twice(client, db):
    post_event(client)
    assert len(store.claim(db, 10)) == 2
    assert store.claim(db, 10) == []

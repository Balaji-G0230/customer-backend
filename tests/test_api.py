from typing import Tuple
from starlette.testclient import TestClient

# ---------- helpers ----------

def _is_ok(body: dict) -> bool:
    """Accept either shape from the API."""
    return body.get("ok") is True or body.get("status") == "ok"

def _post_submit(client: TestClient, *, with_file: bool) -> Tuple:
    data = {
        "firstName": "Alice",
        "lastName": "Doe",
        "email": "alice@example.com",
        "subject": "Hello",
        "message": "Hi there",
    }
    files = {}
    if with_file:
        files = {"file": ("pic.png", b"PNGDATA", "image/png")}
    return client.post("/submit-form", data=data, files=files)

# ---------- tests ----------

def test_health(app_client):
    client, fake, main_mod = app_client
    r = client.get("/health")
    assert r.status_code == 200
    j = r.json()
    assert "kafka_bootstrap" in j
    assert "topic" in j

def test_submit_ok_with_file(app_client):
    client, fake, main_mod = app_client
    resp = _post_submit(client, with_file=True)
    assert resp.status_code == 200
    body = resp.json()
    assert _is_ok(body)
    # Kafka captured
    assert len(fake.sent) >= 1
    topic, payload = fake.sent[-1]
    assert topic == main_mod.KAFKA_TOPIC
    assert payload.get("email") == "alice@example.com"
    assert payload.get("file_path")

def test_submit_ok_without_file(app_client):
    client, fake, main_mod = app_client
    resp = _post_submit(client, with_file=False)
    assert resp.status_code == 200
    body = resp.json()
    assert _is_ok(body)
    topic, payload = fake.sent[-1]
    assert topic == main_mod.KAFKA_TOPIC
    assert payload.get("file_path") is None

def test_validation_error_missing_email(app_client):
    client, fake, main_mod = app_client
    data = {
        "firstName": "x",
        "lastName": "y",
        "subject": "s",
        "message": "m",
    }
    r = client.post("/submit-form", data=data)
    assert r.status_code in (400, 422)

def test_large_message_still_ok(app_client):
    client, fake, main_mod = app_client
    data = {
        "firstName": "A",
        "lastName": "B",
        "email": "alice@example.com",
        "subject": "S",
        "message": "x" * 2000,
    }
    r = client.post("/submit-form", data=data)
    assert r.status_code == 200
    assert _is_ok(r.json())

def test_kafka_failure_does_not_break_api(app_client, monkeypatch):
    client, fake, main_mod = app_client

    class FailingProducer:
        def send(self, topic, value):
            raise RuntimeError("boom")

    monkeypatch.setattr(main_mod, "get_producer", lambda: FailingProducer())
    r = _post_submit(client, with_file=False)
    assert r.status_code == 200
    assert _is_ok(r.json())  # DB save ok even if Kafka fails

def test_list_submissions_returns_recent(app_client):
    client, fake, main_mod = app_client
    # create 2 submissions
    _post_submit(client, with_file=False)
    _post_submit(client, with_file=True)

    r = client.get("/submissions")
    assert r.status_code == 200
    rows = r.json()
    assert isinstance(rows, list) and len(rows) >= 2
    assert {"id","first_name","last_name","email","subject","created_at","file_path"} <= set(rows[0].keys())

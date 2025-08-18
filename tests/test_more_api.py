from io import BytesIO

def _post_form(client, *, with_file=False, **overrides):
    data = {
        "firstName": "Zed",
        "lastName": "Shaw",
        "email": "zed@example.com",
        "subject": "S",
        "message": "M",
    }
    data.update(overrides)
    if with_file:
        files = {"file": ("pic.pdf", b"%PDF-1.4 FAKE", "application/pdf")}
        return client.post("/submit-form", data=data, files=files)
    return client.post("/submit-form", data=data)

def _is_ok(body: dict) -> bool:
    # Your app returns {"status": "ok"} (or "queued"/"accepted") and {"id": ...}
    return (body.get("status") in {"ok", "queued", "accepted"}) or bool(body.get("ok"))

def test_invalid_email_returns_422(app_client):
    client, _, _ = app_client
    r = _post_form(client, email="not-an-email")
    assert r.status_code in (400, 422)

def test_missing_first_name_returns_422(app_client):
    client, _, _ = app_client
    data = {
        # "firstName" missing on purpose
        "lastName": "L",
        "email": "a@b.com",
        "subject": "S",
        "message": "M",
    }
    r = client.post("/submit-form", data=data)
    assert r.status_code in (400, 422)

def test_health_contains_env_values(app_client):
    client, _, main_mod = app_client
    r = client.get("/health")
    assert r.status_code == 200
    h = r.json()
    assert h["status"] == "ok"
    assert h["kafka_bootstrap"] == main_mod.KAFKA_BOOTSTRAP
    assert h["topic"] == main_mod.KAFKA_TOPIC

def test_kafka_event_topic_and_payload_match(app_client):
    client, fake, main_mod = app_client
    r = _post_form(client, with_file=False, subject="Kafka Check")
    assert r.status_code == 200 and _is_ok(r.json())
    body = r.json()
    # ensure producer was called
    assert len(fake.sent) >= 1
    topic, payload = fake.sent[-1]
    assert topic == main_mod.KAFKA_TOPIC
    # payload schema sanity
    assert payload["id"] == body["id"]
    assert payload["email"] == "zed@example.com"
    assert payload["subject"] == "Kafka Check"
    assert set(("id","first_name","last_name","email","subject","message","file_path")).issubset(payload.keys())

def test_file_upload_saves_path_and_extension(app_client):
    client, _, _ = app_client
    r = _post_form(client, with_file=True)
    assert r.status_code == 200 and _is_ok(r.json())
    new_id = r.json()["id"]

    r2 = client.get("/submissions")
    assert r2.status_code == 200
    rows = r2.json()
    hit = next(x for x in rows if x["id"] == new_id)
    assert hit["file_path"] and hit["file_path"].endswith(".pdf")

def test_without_file_file_path_is_nullish(app_client):
    client, _, _ = app_client
    r = _post_form(client, with_file=False)
    assert r.status_code == 200 and _is_ok(r.json())
    new_id = r.json()["id"]

    rows = client.get("/submissions").json()
    hit = next(x for x in rows if x["id"] == new_id)
    assert hit["file_path"] is None or hit["file_path"] == ""

def test_long_names_accepted(app_client):
    client, _, _ = app_client
    long = "x" * 256
    r = _post_form(client, firstName=long, lastName=long)
    assert r.status_code == 200 and _is_ok(r.json())

def test_submissions_are_descending_by_id(app_client):
    client, _, _ = app_client
    _post_form(client, subject="A")
    _post_form(client, subject="B")
    rr = client.get("/submissions")
    assert rr.status_code == 200
    rows = rr.json()
    assert len(rows) >= 2
    assert rows[0]["id"] > rows[1]["id"]

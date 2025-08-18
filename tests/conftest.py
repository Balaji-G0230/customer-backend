import os
from importlib import reload
import pytest
from fastapi.testclient import TestClient

@pytest.fixture()
def app_client(tmp_path, monkeypatch):
    # isolated uploads dir for test
    upload_dir = tmp_path / "uploads"
    upload_dir.mkdir(parents=True, exist_ok=True)

    # env so main.py reads them at import time
    os.environ["UPLOAD_DIR"] = str(upload_dir)
    os.environ.setdefault("KAFKA_BOOTSTRAP", "localhost:9094")
    os.environ.setdefault("KAFKA_TOPIC", "customer.notifications")

    # import after env set
    import main as main_mod
    reload(main_mod)

    # fake Kafka producer (default)
    class FakeProducer:
        def __init__(self):
            self.sent = []
        def send(self, topic, value):
            self.sent.append((topic, value))

    fake = FakeProducer()
    monkeypatch.setattr(main_mod, "get_producer", lambda: fake)

    client = TestClient(main_mod.app)
    try:
        yield client, fake, main_mod
    finally:
        client.close()
        # close SQLite connection to avoid ResourceWarning
        try:
            main_mod.engine.dispose()
        except Exception:
            pass

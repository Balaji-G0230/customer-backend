# main.py
import os
import uuid
import shutil
import json
import logging
from typing import Optional

from fastapi import FastAPI, UploadFile, File, Form, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import EmailStr
from sqlalchemy.orm import Session

from db import SessionLocal, engine, Base
from models import Submission

# Lazy Kafka producer (only built if used)
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# ---- Env config (safe defaults) ----
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "customer.notifications")
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "/tmp/customer_uploads")

# ---- Logging ----
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("customer-backend")

# ---- App ----
app = FastAPI(title="Customer Form API")

# DB: create tables once
Base.metadata.create_all(bind=engine)

# CORS (React dev server)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Files dir
os.makedirs(UPLOAD_DIR, exist_ok=True)

# ---- DB session helper ----
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ---- Lazy Kafka producer (so startup doesn’t fail if broker is still booting) ----
_producer = None

def get_producer():
    """
    Build a KafkaProducer only when needed. Tests monkeypatch this to a fake.
    """
    global _producer
    if _producer is None:
        from kafka import KafkaProducer  # import here to avoid import cost if unused
        log.info(f"Initializing KafkaProducer to {KAFKA_BOOTSTRAP}")
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=5,
            linger_ms=10,
        )
    return _producer

@app.get("/health")
def health():
    return {
        "status": "ok",
        "kafka_bootstrap": KAFKA_BOOTSTRAP,
        "topic": KAFKA_TOPIC,
    }

@app.post("/submit-form")
async def submit_form(
    firstName: str = Form(...),
    lastName: str  = Form(...),
    email: EmailStr = Form(...),
    subject: str = Form(...),
    message: str = Form(...),
    file: Optional[UploadFile] = File(None),
    db: Session = Depends(get_db),
):
    # Save file (if provided)
    saved_file_path = None
    if file and getattr(file, "filename", ""):
        ext = os.path.splitext(file.filename)[1]
        fname = f"{uuid.uuid4().hex}{ext}"
        saved_file_path = os.path.join(UPLOAD_DIR, fname)
        with open(saved_file_path, "wb") as out:
            shutil.copyfileobj(file.file, out)

    # Persist to DB
    rec = Submission(
        first_name=firstName,
        last_name=lastName,
        email=str(email),
        subject=subject,
        message=message,
        file_path=saved_file_path,
    )
    db.add(rec)
    db.commit()
    db.refresh(rec)

    # Publish to Kafka (non-blocking; API still returns 200 if it fails)
    event = {
        "id": rec.id,
        "first_name": rec.first_name,
        "last_name": rec.last_name,
        "email": rec.email,
        "subject": rec.subject,
        "message": rec.message,
        "file_path": rec.file_path,
    }
    kafka_status = "sent"
    try:
        prod = get_producer()
        prod.send(KAFKA_TOPIC, value=event)
    except Exception as e:
        kafka_status = "failed"
        log.error(f"Kafka publish failed for id={rec.id}: {e}")

    # IMPORTANT for tests: always include ok=True and status="ok"
    return {
        "ok": True,
        "status": "ok",
        "id": rec.id,
        "message": "Form received",
        "kafka": kafka_status,
    }

@app.get("/submissions")
def list_submissions(db: Session = Depends(get_db)):
    rows = db.query(Submission).order_by(Submission.id.desc()).all()
    return [
        {
            "id": s.id,
            "first_name": s.first_name,
            "last_name": s.last_name,
            "email": s.email,
            "subject": s.subject,
            "created_at": s.created_at.isoformat(),
            "file_path": s.file_path,
        }
        for s in rows
    ]

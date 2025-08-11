# main.py
import os, uuid, shutil, json, logging
from typing import Optional

from fastapi import FastAPI, UploadFile, File, Form, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import EmailStr

from sqlalchemy.orm import Session
from db import SessionLocal, engine, Base
from models import Submission

# --- NEW: env + Kafka ---
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()  # reads ~/customer-backend/.env

# App config (env-driven with safe defaults)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "contact-submissions")
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "/tmp/customer_uploads")

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("customer-backend")

# FastAPI app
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

# DB session helper
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# --- NEW: lazy Kafka producer (so startup doesn’t fail if broker is still booting) ---
_producer: Optional[KafkaProducer] = None
def get_producer() -> KafkaProducer:
    global _producer
    if _producer is None:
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
    file: UploadFile | None = File(None),
    db: Session = Depends(get_db),
):
    # Save file (if provided)
    saved_file_path = None
    if file and file.filename:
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

    # --- NEW: publish to Kafka (non-blocking) ---
    event = {
        "id": rec.id,
        "first_name": rec.first_name,
        "last_name": rec.last_name,
        "email": rec.email,
        "subject": rec.subject,
        "message": rec.message,
        "file_path": rec.file_path,
    }
    try:
        get_producer().send(KAFKA_TOPIC, value=event)
        log.info(f"Published to Kafka topic '{KAFKA_TOPIC}': id={rec.id}")
    except Exception as e:
        # Don’t fail the API request if Kafka publish hiccups (DB save already succeeded)
        log.error(f"Kafka publish failed for id={rec.id}: {e}")

    return {"ok": True, "id": rec.id, "message": "Form received"}

@app.get("/submissions")
def list_submissions(db: Session = Depends(get_db)):
    rows = (
        db.query(Submission)
        .order_by(Submission.id.desc())
        .all()
    )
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

from datetime import datetime, timezone

from sqlalchemy import Column, Integer, String, DateTime
from db import Base

class Submission(Base):
    __tablename__ = "submissions"

    id = Column(Integer, primary_key=True, index=True)
    first_name = Column(String, nullable=False)
    last_name  = Column(String, nullable=False)
    email      = Column(String, nullable=False, index=True)
    subject    = Column(String, nullable=False)
    message    = Column(String, nullable=False)
    file_path  = Column(String, nullable=True)

    # Use timezone-aware UTC timestamp (replaces deprecated datetime.utcnow())
    created_at = Column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )

from datetime import datetime, timezone

from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import func

from app.extensions import db


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class IncomingWebhook(db.Model):
    __tablename__ = "incoming_webhooks"

    id = db.Column(db.Integer, primary_key=True)
    source = db.Column(db.String(50), nullable=False)
    source_id = db.Column(db.String(255), nullable=False)
    payload = db.Column(JSONB, nullable=False)
    received_at = db.Column(
        db.DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    status = db.Column(
        db.Enum("active", "delivered", "dead_letter", name="webhook_status"),
        nullable=False,
        default="active",
        server_default="active",
    )
    # A manual retry starts a new delivery cycle with a fresh attempt budget.
    cycle = db.Column(db.Integer, nullable=False, default=1, server_default="1")

    __table_args__ = (
        db.UniqueConstraint(
            "source",
            "source_id",
            name="uq_incoming_webhook_source_source_id",
        ),
        db.Index("ix_incoming_webhooks_status_received_at", "status", "received_at"),
        db.Index("ix_incoming_webhooks_source_received_at", "source", "received_at"),
        db.CheckConstraint("cycle >= 1", name="ck_incoming_webhooks_cycle_positive"),
    )


class Destination(db.Model):
    __tablename__ = "destination"

    id = db.Column(db.Integer, primary_key=True)
    source = db.Column(db.String(50), nullable=False, unique=True)
    url = db.Column(db.String(2048), nullable=False)
    # Inbound verification secret only. It is never sent or displayed.
    secret_token = db.Column(db.String(255), nullable=False)
    is_active = db.Column(db.Boolean, nullable=False, default=True, server_default="true")


class RetryAttempt(db.Model):
    __tablename__ = "retry_attempt"

    id = db.Column(db.Integer, primary_key=True)
    incoming_webhook_id = db.Column(
        db.Integer, db.ForeignKey("incoming_webhooks.id"), nullable=False
    )
    destination_id = db.Column(
        db.Integer, db.ForeignKey("destination.id"), nullable=False
    )
    cycle = db.Column(db.Integer, nullable=False, default=1, server_default="1")
    attempt_number = db.Column(db.Integer, nullable=False)
    status = db.Column(
        db.Enum(
            "pending", "processing", "delivered", "failed", name="attempt_status"
        ),
        nullable=False,
        default="pending",
        server_default="pending",
    )
    response_code = db.Column(db.Integer)
    response_message = db.Column(db.Text)
    error_message = db.Column(db.Text)
    attempted_at = db.Column(
        db.DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    duration_ms = db.Column(db.Integer)
    next_retry_at = db.Column(db.DateTime(timezone=True))
    # A processing attempt owns a short lease. Expired leases are recovered.
    lease_expires_at = db.Column(db.DateTime(timezone=True))

    __table_args__ = (
        db.UniqueConstraint(
            "incoming_webhook_id",
            "cycle",
            "attempt_number",
            name="uq_retry_attempt_webhook_cycle_number",
        ),
        db.Index("ix_retry_attempt_status_next_retry_at", "status", "next_retry_at"),
        db.Index("ix_retry_attempt_status_lease_expires_at", "status", "lease_expires_at"),
        db.Index("ix_retry_attempt_webhook_cycle", "incoming_webhook_id", "cycle"),
        db.CheckConstraint("attempt_number >= 1", name="ck_retry_attempt_number_positive"),
        db.CheckConstraint("cycle >= 1", name="ck_retry_attempt_cycle_positive"),
        db.CheckConstraint(
            "duration_ms IS NULL OR duration_ms >= 0",
            name="ck_retry_attempt_duration_non_negative",
        ),
    )


class ManualRetry(db.Model):
    __tablename__ = "manual_retry"

    id = db.Column(db.Integer, primary_key=True)
    incoming_webhook_id = db.Column(
        db.Integer, db.ForeignKey("incoming_webhooks.id"), nullable=False
    )
    actor = db.Column(db.String(150), nullable=False)
    new_cycle = db.Column(db.Integer, nullable=False)
    created_at = db.Column(
        db.DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    __table_args__ = (
        db.Index("ix_manual_retry_webhook", "incoming_webhook_id", "created_at"),
    )

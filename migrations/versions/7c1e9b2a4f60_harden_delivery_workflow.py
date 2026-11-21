"""harden delivery workflow

Revision ID: 7c1e9b2a4f60
Revises: 1cba893ec847
Create Date: 2026-11-17 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "7c1e9b2a4f60"
down_revision: Union[str, Sequence[str], None] = "1cba893ec847"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.alter_column(
        "incoming_webhooks",
        "received_at",
        existing_type=sa.DateTime(),
        type_=sa.DateTime(timezone=True),
        existing_nullable=False,
        postgresql_using="received_at AT TIME ZONE 'UTC'",
    )
    op.add_column(
        "incoming_webhooks",
        sa.Column("cycle", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.create_index(
        "ix_incoming_webhooks_status_received_at",
        "incoming_webhooks",
        ["status", "received_at"],
    )
    op.create_index(
        "ix_incoming_webhooks_source_received_at",
        "incoming_webhooks",
        ["source", "received_at"],
    )
    op.create_check_constraint(
        "ck_incoming_webhooks_cycle_positive", "incoming_webhooks", "cycle >= 1"
    )

    op.add_column(
        "destination",
        sa.Column(
            "is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False
        ),
    )
    op.alter_column(
        "destination",
        "url",
        existing_type=sa.String(length=255),
        type_=sa.String(length=2048),
        existing_nullable=False,
    )

    op.alter_column(
        "retry_attempt", "responce_code", new_column_name="response_code"
    )
    op.alter_column(
        "retry_attempt", "responce_message", new_column_name="response_message"
    )
    op.alter_column("retry_attempt", "created_at", new_column_name="attempted_at")
    op.execute(
        "UPDATE retry_attempt SET response_code = NULL WHERE response_code = ''"
    )
    op.alter_column(
        "retry_attempt",
        "response_code",
        existing_type=sa.String(length=255),
        type_=sa.Integer(),
        postgresql_using=(
            "CASE WHEN response_code ~ '^[0-9]+$' "
            "THEN response_code::integer ELSE NULL END"
        ),
    )
    op.alter_column(
        "retry_attempt",
        "response_message",
        existing_type=sa.String(length=255),
        type_=sa.Text(),
    )
    op.alter_column(
        "retry_attempt",
        "error_message",
        existing_type=sa.String(length=255),
        type_=sa.Text(),
    )
    op.execute("UPDATE retry_attempt SET attempted_at = now() WHERE attempted_at IS NULL")
    op.alter_column(
        "retry_attempt",
        "attempted_at",
        existing_type=sa.DateTime(),
        type_=sa.DateTime(timezone=True),
        existing_nullable=True,
        nullable=False,
        postgresql_using="attempted_at AT TIME ZONE 'UTC'",
    )
    op.alter_column(
        "retry_attempt",
        "next_retry_at",
        existing_type=sa.DateTime(),
        type_=sa.DateTime(timezone=True),
        existing_nullable=True,
        postgresql_using="next_retry_at AT TIME ZONE 'UTC'",
    )
    op.add_column(
        "retry_attempt",
        sa.Column("cycle", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.add_column("retry_attempt", sa.Column("duration_ms", sa.Integer()))
    op.add_column(
        "retry_attempt", sa.Column("lease_expires_at", sa.DateTime(timezone=True))
    )
    op.create_unique_constraint(
        "uq_retry_attempt_webhook_cycle_number",
        "retry_attempt",
        ["incoming_webhook_id", "cycle", "attempt_number"],
    )
    op.create_index(
        "ix_retry_attempt_status_lease_expires_at",
        "retry_attempt",
        ["status", "lease_expires_at"],
    )
    op.create_index(
        "ix_retry_attempt_webhook_cycle",
        "retry_attempt",
        ["incoming_webhook_id", "cycle"],
    )
    op.create_check_constraint(
        "ck_retry_attempt_number_positive", "retry_attempt", "attempt_number >= 1"
    )
    op.create_check_constraint(
        "ck_retry_attempt_cycle_positive", "retry_attempt", "cycle >= 1"
    )
    op.create_check_constraint(
        "ck_retry_attempt_duration_non_negative",
        "retry_attempt",
        "duration_ms IS NULL OR duration_ms >= 0",
    )

    op.create_table(
        "manual_retry",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("incoming_webhook_id", sa.Integer(), nullable=False),
        sa.Column("actor", sa.String(length=150), nullable=False),
        sa.Column("new_cycle", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["incoming_webhook_id"], ["incoming_webhooks.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_manual_retry_webhook",
        "manual_retry",
        ["incoming_webhook_id", "created_at"],
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("ix_manual_retry_webhook", table_name="manual_retry")
    op.drop_table("manual_retry")

    op.drop_constraint(
        "ck_retry_attempt_duration_non_negative", "retry_attempt", type_="check"
    )
    op.drop_constraint(
        "ck_retry_attempt_cycle_positive", "retry_attempt", type_="check"
    )
    op.drop_constraint(
        "ck_retry_attempt_number_positive", "retry_attempt", type_="check"
    )
    op.drop_index("ix_retry_attempt_webhook_cycle", table_name="retry_attempt")
    op.drop_index(
        "ix_retry_attempt_status_lease_expires_at", table_name="retry_attempt"
    )
    op.drop_constraint(
        "uq_retry_attempt_webhook_cycle_number", "retry_attempt", type_="unique"
    )
    op.drop_column("retry_attempt", "lease_expires_at")
    op.drop_column("retry_attempt", "duration_ms")
    op.drop_column("retry_attempt", "cycle")

    op.alter_column(
        "retry_attempt",
        "next_retry_at",
        existing_type=sa.DateTime(timezone=True),
        type_=sa.DateTime(),
        existing_nullable=True,
        postgresql_using="next_retry_at AT TIME ZONE 'UTC'",
    )
    op.alter_column(
        "retry_attempt",
        "attempted_at",
        existing_type=sa.DateTime(timezone=True),
        type_=sa.DateTime(),
        existing_nullable=False,
        nullable=True,
        postgresql_using="attempted_at AT TIME ZONE 'UTC'",
    )
    op.alter_column(
        "retry_attempt",
        "error_message",
        existing_type=sa.Text(),
        type_=sa.String(length=255),
    )
    op.alter_column(
        "retry_attempt",
        "response_message",
        existing_type=sa.Text(),
        type_=sa.String(length=255),
    )
    op.alter_column(
        "retry_attempt",
        "response_code",
        existing_type=sa.Integer(),
        type_=sa.String(length=255),
        postgresql_using="response_code::text",
    )
    op.alter_column("retry_attempt", "attempted_at", new_column_name="created_at")
    op.alter_column(
        "retry_attempt", "response_message", new_column_name="responce_message"
    )
    op.alter_column("retry_attempt", "response_code", new_column_name="responce_code")

    op.alter_column(
        "destination",
        "url",
        existing_type=sa.String(length=2048),
        type_=sa.String(length=255),
        existing_nullable=False,
    )
    op.drop_column("destination", "is_active")

    op.drop_constraint(
        "ck_incoming_webhooks_cycle_positive", "incoming_webhooks", type_="check"
    )
    op.drop_index(
        "ix_incoming_webhooks_source_received_at", table_name="incoming_webhooks"
    )
    op.drop_index(
        "ix_incoming_webhooks_status_received_at", table_name="incoming_webhooks"
    )
    op.drop_column("incoming_webhooks", "cycle")
    op.alter_column(
        "incoming_webhooks",
        "received_at",
        existing_type=sa.DateTime(timezone=True),
        type_=sa.DateTime(),
        existing_nullable=False,
        postgresql_using="received_at AT TIME ZONE 'UTC'",
    )

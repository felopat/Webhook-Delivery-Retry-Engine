"""Slice 2: endpoint signing_secret, delivery scheduling/statuses, delivery_attempts.

Revision ID: 0002_slice2_worker_and_signing
Revises: 0001_initial_schema
Create Date: 2026-12-25 14:00:00.000000
"""
import secrets
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0002_slice2_worker_and_signing"
down_revision: str | None = "0001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("endpoints", sa.Column("signing_secret", sa.Text(), nullable=True))

    bind = op.get_bind()
    rows = bind.execute(sa.text("SELECT id FROM endpoints WHERE signing_secret IS NULL")).fetchall()
    for row in rows:
        secret = f"whsec_{secrets.token_hex(32)}"
        bind.execute(
            sa.text("UPDATE endpoints SET signing_secret = :secret WHERE id = :id"),
            {"secret": secret, "id": row.id},
        )

    op.alter_column("endpoints", "signing_secret", nullable=False)

    op.add_column(
        "deliveries",
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )

    op.drop_constraint(
        op.f("ck_deliveries_valid_status"),
        "deliveries",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_deliveries_valid_status"),
        "deliveries",
        "status IN ('pending', 'processing', 'delivered', 'failed', 'dead')",
    )

    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_deliveries_due "
        "ON deliveries (next_attempt_at) WHERE status = 'pending';"
    )

    op.create_table(
        "delivery_attempts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("delivery_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "attempted_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["deliveries.id"],
            name=op.f("fk_delivery_attempts_delivery_id_deliveries"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_delivery_attempts")),
        sa.UniqueConstraint(
            "delivery_id",
            "attempt_number",
            name="uq_delivery_attempts_delivery_attempt",
        ),
    )
    op.create_index(
        op.f("ix_delivery_attempts_delivery_id"),
        "delivery_attempts",
        ["delivery_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_delivery_attempts_delivery_id"), table_name="delivery_attempts")
    op.drop_table("delivery_attempts")

    op.execute("DROP INDEX IF EXISTS ix_deliveries_due;")

    op.drop_constraint(
        op.f("ck_deliveries_valid_status"),
        "deliveries",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_deliveries_valid_status"),
        "deliveries",
        "status IN ('pending', 'delivered', 'failed')",
    )

    op.drop_column("deliveries", "next_attempt_at")
    op.drop_column("endpoints", "signing_secret")

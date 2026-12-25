"""reset users primary-key sequence after manually assigned demo IDs

Revision ID: 20261226_0003
Revises: 20261125_0002
Create Date: 2026-12-26
"""

from alembic import op


revision = "20261226_0003"
down_revision = "20261125_0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "SELECT setval(pg_get_serial_sequence('users', 'id'), "
        "COALESCE((SELECT MAX(id) FROM users), 0) + 1, false)"
    )


def downgrade() -> None:
    pass

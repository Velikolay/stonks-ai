"""Enable pgvector and create the updated_at trigger function

The RAG system keeps its vectors in a table llama-index creates on first
use, so this migration only enables the extension it needs. The trigger
function stamps ``updated_at`` on the tables of later migrations.

Revision ID: 0001
Revises:
Create Date: 2024-08-04 00:00:00.000000

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute(
        """
        CREATE OR REPLACE FUNCTION update_updated_at_column()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = CURRENT_TIMESTAMP;
            RETURN NEW;
        END;
        $$ language 'plpgsql';
    """
    )


def downgrade() -> None:
    # A database the earlier 0001 built still has its unused RAG table.
    op.execute("DROP TABLE IF EXISTS public.documents CASCADE")
    op.execute("DROP FUNCTION IF EXISTS similarity_search(vector, float, int)")
    op.execute("DROP FUNCTION IF EXISTS update_updated_at_column()")
    # The extension stays: the RAG system's own table may use it.

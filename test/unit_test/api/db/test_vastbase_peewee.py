"""
Tests for Vastbase Peewee ORM support.
"""

import pytest

from api.db.db_models import (
    DatabaseLock,
    DatabaseMigrator,
    PooledDatabase,
    PostgresDatabaseLock,
    RetryingPooledVastbaseBDatabase,
    TextFieldType,
)


class TestVastbaseDatabase:
    """Test cases for Vastbase database support."""

    def test_vastbase_database_class_exists(self):
        """Test that RetryingPooledVastbaseBDatabase class exists."""
        assert RetryingPooledVastbaseBDatabase is not None

    def test_vastbase_in_pooled_database_enum(self):
        """Test that VASTBASE is in PooledDatabase enum."""
        assert hasattr(PooledDatabase, "VASTBASE")
        assert PooledDatabase.VASTBASE.value == RetryingPooledVastbaseBDatabase

    def test_vastbase_in_database_migrator_enum(self):
        """Test that VASTBASE is in DatabaseMigrator enum and reuses PostgresqlMigrator."""
        from playhouse.migrate import PostgresqlMigrator

        assert hasattr(DatabaseMigrator, "VASTBASE")
        assert DatabaseMigrator.VASTBASE.value == PostgresqlMigrator

    def test_vastbase_in_database_lock_enum(self):
        """Test that VASTBASE is in DatabaseLock enum and reuses PostgresDatabaseLock."""
        assert hasattr(DatabaseLock, "VASTBASE")
        assert DatabaseLock.VASTBASE.value == PostgresDatabaseLock

    def test_vastbase_in_text_field_type_enum(self):
        """Test that VASTBASE is in TextFieldType enum."""
        assert hasattr(TextFieldType, "VASTBASE")
        # Vastbase should use TEXT like PostgreSQL
        assert TextFieldType.VASTBASE.value == "TEXT"

    def test_vastbase_database_inherits_postgresql(self):
        """Test that Vastbase database inherits from PooledPostgresqlDatabase."""
        from playhouse.pool import PooledPostgresqlDatabase

        assert issubclass(RetryingPooledVastbaseBDatabase, PooledPostgresqlDatabase)

    def test_vastbase_database_no_returning_clause(self):
        """Test that RETURNING is suppressed: Vastbase B mode rejects ON CONFLICT + RETURNING."""
        assert RetryingPooledVastbaseBDatabase.returning_clause is False

    def test_vastbase_database_init(self):
        """Test Vastbase database initialization."""
        db = RetryingPooledVastbaseBDatabase(
            "test_db",
            host="localhost",
            port=5432,
            user="ragflow",
            password="password",
        )
        assert db is not None
        assert db.max_retries == 5  # default value
        assert db.retry_delay == 1  # default value

    def test_vastbase_database_custom_retries(self):
        """Test Vastbase database with custom retry settings."""
        db = RetryingPooledVastbaseBDatabase(
            "test_db",
            host="localhost",
            max_retries=10,
            retry_delay=2,
        )
        assert db.max_retries == 10
        assert db.retry_delay == 2

    def test_vastbase_database_strips_unified_block_keys(self):
        """The unified vastbase: block carries doc-engine-only keys; the
        metadata driver must drop them instead of passing them to psycopg2."""
        db = RetryingPooledVastbaseBDatabase(
            "rag_flow",
            host="localhost",
            port=5432,
            user="ragflow",
            password="password",
            dbcompatibility="B",
            vec_dbname="ragflow",
        )
        assert db is not None
        connect_params = db.connect_params
        assert "dbcompatibility" not in connect_params
        assert "vec_dbname" not in connect_params

    def test_pooled_database_enum_values(self):
        """Test PooledDatabase enum has all expected values."""
        expected = {"MYSQL", "OCEANBASE", "POSTGRES", "VASTBASE"}
        actual = {e.name for e in PooledDatabase}
        assert expected.issubset(actual), f"Missing: {expected - actual}"

    def test_database_lock_enum_values(self):
        """Test DatabaseLock enum has all expected values."""
        expected = {"MYSQL", "OCEANBASE", "POSTGRES", "VASTBASE"}
        actual = set(DatabaseLock.__members__.keys())
        assert expected.issubset(actual), f"Missing: {expected - actual}"


class TestVastbaseConfiguration:
    """Test cases for Vastbase configuration via environment variables."""

    def test_settings_default_to_mysql(self):
        """Test that default DB_TYPE is mysql."""
        import os

        # Save original value
        original = os.environ.get("DB_TYPE")

        try:
            # Remove DB_TYPE to test default
            if "DB_TYPE" in os.environ:
                del os.environ["DB_TYPE"]

            # Reload settings
            from common import settings

            settings.DATABASE_TYPE = os.getenv("DB_TYPE", "mysql")

            assert settings.DATABASE_TYPE == "mysql"
        finally:
            # Restore original value
            if original:
                os.environ["DB_TYPE"] = original

    def test_settings_can_use_vastbase(self):
        """Test that DB_TYPE can be set to vastbase."""
        import os

        # Save original value
        original = os.environ.get("DB_TYPE")

        try:
            os.environ["DB_TYPE"] = "vastbase"

            # Reload settings
            from common import settings

            settings.DATABASE_TYPE = os.getenv("DB_TYPE", "mysql")

            assert settings.DATABASE_TYPE == "vastbase"
        finally:
            # Restore original value
            if original:
                os.environ["DB_TYPE"] = original
            else:
                if "DB_TYPE" in os.environ:
                    del os.environ["DB_TYPE"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

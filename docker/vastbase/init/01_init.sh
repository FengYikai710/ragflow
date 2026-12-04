#!/bin/bash
set -e

# 01_init.sh — Vastbase first-time initialization
# Reads VB_USERNAME and VB_PASSWORD from environment variables
# (injected by docker-compose.yml -> .env)
# Creates user and databases, grants all privileges.

VB_USER="${VB_USERNAME:-ragflow}"
# Default must satisfy Vastbase password policy
# (upper + lower + digit + special chars, >= 8 chars)
VB_PASS="${VB_PASSWORD:-Infini_Rag@123}"
VB_VEC_DB="${VB_VEC_DBNAME:-ragflow}"
VB_META_DB="${VB_META_DBNAME:-rag_flow}"

# ── Step 1: Create user (must be in a DO block) ──────────────────────────
# Contains the password in cleartext: mktemp gives 0600 perms, and the EXIT
# trap removes it even when `set -e` aborts on a failed vsql call.
SQL_FILE="$(mktemp /tmp/init_vastbase.XXXXXX.sql)"
trap 'rm -f "${SQL_FILE}"' EXIT

cat > "${SQL_FILE}" << SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${VB_USER}') THEN
        CREATE ROLE ${VB_USER} LOGIN PASSWORD '${VB_PASS}';
    END IF;
END
\$\$;
SQL

echo "Creating user ${VB_USER}..."
vsql -f "${SQL_FILE}"

# ── Step 2-4: Create the doc and metadata databases, grant privileges ────
# CREATE DATABASE requires a transaction commit and cannot run inside a
# PL/pgSQL block; schema grants must connect to each database.

for db in "${VB_VEC_DB}" "${VB_META_DB}"; do
    echo "Creating database ${db}..."
    vsql -c "CREATE DATABASE ${db} OWNER ${VB_USER}" 2>/dev/null \
        || echo "  Database '${db}' already exists"

    echo "Granting privileges on ${db}..."
    vsql -c "GRANT ALL PRIVILEGES ON DATABASE ${db} TO ${VB_USER};"
    vsql -d "${db}" -c "GRANT ALL ON SCHEMA public TO ${VB_USER};"
    vsql -d "${db}" -c "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO ${VB_USER};"
    vsql -d "${db}" -c "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO ${VB_USER};"
done

echo "ragflow initialization complete."

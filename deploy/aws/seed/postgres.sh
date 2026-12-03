# Runs in the seed task (postgres image). Creates SchemaBot's state database
# and the shop sample tables. Safe to run again.
set -eu
export PGHOST="$DB_HOST" PGUSER="$DB_USER" PGPASSWORD="$DB_PASSWORD" PGSSLMODE=require
psql -v ON_ERROR_STOP=1 -d postgres <<'SQL'
SELECT 'CREATE DATABASE schemabot' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'schemabot')\gexec
SQL
psql -v ON_ERROR_STOP=1 -d shop <<'SQL'
CREATE TABLE IF NOT EXISTS customers (id bigint PRIMARY KEY, email varchar(255) NOT NULL);
CREATE TABLE IF NOT EXISTS orders (id bigint PRIMARY KEY, customer_id bigint NOT NULL, status varchar(32) NOT NULL DEFAULT 'pending');
INSERT INTO customers VALUES (1, 'alex@example.com') ON CONFLICT DO NOTHING;
INSERT INTO orders VALUES (1, 1, 'pending') ON CONFLICT DO NOTHING;
SQL
echo "seeded shop and created schemabot"

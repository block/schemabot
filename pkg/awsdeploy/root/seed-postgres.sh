# Creates the shop sample database. Each statement leaves existing objects alone.
set -eu
export PGHOST="$DB_HOST" PGUSER="$DB_USER" PGPASSWORD="$DB_PASSWORD" PGSSLMODE=require
if [ -z "$(psql -d schemabot -tAc "SELECT 1 FROM pg_database WHERE datname = 'shop'")" ]; then
  psql -v ON_ERROR_STOP=1 -d schemabot -c "CREATE DATABASE shop"
fi
psql -v ON_ERROR_STOP=1 -d shop <<'SQL'
CREATE TABLE IF NOT EXISTS customers (
  id bigint PRIMARY KEY,
  email varchar(255) NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
  id bigint PRIMARY KEY,
  customer_id bigint NOT NULL,
  status varchar(32) NOT NULL DEFAULT 'pending'
);
INSERT INTO customers VALUES (1, 'alex@example.com') ON CONFLICT DO NOTHING;
INSERT INTO orders VALUES (1, 1, 'pending') ON CONFLICT DO NOTHING;
SQL
echo "created the shop database"

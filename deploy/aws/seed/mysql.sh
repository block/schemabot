# Runs in the seed task (mysql image). Creates SchemaBot's state database
# and the shop sample tables. Safe to run again.
set -eu
export MYSQL_PWD="$DB_PASSWORD"
mysql -h "$DB_HOST" -u "$DB_USER" --ssl-mode=REQUIRED shop <<'SQL'
CREATE DATABASE IF NOT EXISTS schemabot;
CREATE TABLE IF NOT EXISTS customers (id bigint unsigned NOT NULL, email varchar(255) NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
CREATE TABLE IF NOT EXISTS orders (id bigint unsigned NOT NULL, customer_id bigint unsigned NOT NULL, status varchar(32) NOT NULL DEFAULT 'pending', PRIMARY KEY (id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
INSERT IGNORE INTO customers VALUES (1, 'alex@example.com');
INSERT IGNORE INTO orders VALUES (1, 1, 'pending');
SQL
echo "seeded shop and created schemabot"

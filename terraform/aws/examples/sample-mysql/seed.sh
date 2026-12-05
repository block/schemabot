# Creates the shop sample database. Each statement leaves existing objects alone.
set -eu
export MYSQL_PWD="$DB_PASSWORD"
mysql -h "$DB_HOST" -u "$DB_USER" --ssl-mode=REQUIRED <<'SQL'
CREATE DATABASE IF NOT EXISTS shop;
USE shop;
CREATE TABLE IF NOT EXISTS customers (
  id bigint unsigned NOT NULL,
  email varchar(255) NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
CREATE TABLE IF NOT EXISTS orders (
  id bigint unsigned NOT NULL,
  customer_id bigint unsigned NOT NULL,
  status varchar(32) NOT NULL DEFAULT 'pending',
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
INSERT IGNORE INTO customers VALUES (1, 'alex@example.com');
INSERT IGNORE INTO orders VALUES (1, 1, 'pending');
SQL
echo "created the shop database"

# Database Setup Guide

Run database scripts from project root after Docker services are up.

## Prerequisites

Set required environment variables before running local scripts:

```powershell
$env:MYSQL_HOST='localhost'
$env:MYSQL_USER='admin'
$env:MYSQL_PASSWORD='<your-password>'
$env:MYSQL_DATABASE='project_db'
```

## Upgrade An Existing Database

`init-scripts/01_init.sql` only runs on an empty MySQL volume. For an existing database, preview and then apply the missing columns and constraints:

```powershell
python scripts/database/migrate_schema.py
python scripts/database/migrate_schema.py --apply
```

## Load Lookup Data

```powershell
python scripts/database/load_file.py
```

Loads:

- `data/customers.csv` -> `customers`
- `data/payment_method.csv` -> `payment_method`

## Generate Orders

```powershell
$env:MAX_ORDERS='1000'
$env:ORDER_SLEEP_SECONDS='0'
python scripts/database/generate_orders.py
```

`generate_orders.py` requires books to exist first, because `order_details.product_id` references `books(id)`.

## Verify

```powershell
docker exec mysql-db mysql -u$env:MYSQL_USER -p$env:MYSQL_PASSWORD project_db -e "SELECT COUNT(*) AS customers FROM customers; SELECT COUNT(*) AS payment_method FROM payment_method; SELECT COUNT(*) AS orders FROM orders; SELECT COUNT(*) AS order_details FROM order_details;"
```

Do not commit real passwords. Keep local credentials in ignored `.env` or shell environment.

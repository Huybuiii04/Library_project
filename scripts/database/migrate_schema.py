"""Bring an existing MySQL database in line with init-scripts/01_init.sql.

Prints the missing changes by default; pass --apply to execute them.
Safe to run repeatedly.
"""

import sys
from pathlib import Path

import mysql.connector

BASE_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(BASE_DIR))

from scripts.utils import get_mysql_config

AUTO_UPDATED = "TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"


def pending_changes(cursor):
    """Return the ALTER statements still needed by the connected database."""
    cursor.execute(
        "SELECT table_name, column_name, extra FROM information_schema.columns "
        "WHERE table_schema = DATABASE()"
    )
    columns = {(table, column): extra.lower() for table, column, extra in cursor.fetchall()}
    changes = []

    if ("order_details", "created_at") not in columns:
        changes.append("ALTER TABLE order_details ADD COLUMN created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
    for table in ("order_details", "orders"):
        if (table, "updated_at") not in columns:
            changes.append(f"ALTER TABLE {table} ADD COLUMN updated_at {AUTO_UPDATED}")
    if "on update" not in columns[("customers", "updated_at")]:
        changes.append(f"ALTER TABLE customers MODIFY COLUMN updated_at {AUTO_UPDATED}")

    cursor.execute(
        "SELECT COUNT(*) FROM information_schema.key_column_usage "
        "WHERE table_schema = DATABASE() AND table_name = 'order_details' "
        "AND column_name = 'product_id' AND referenced_table_name = 'books'"
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            "SELECT COUNT(*) FROM order_details d LEFT JOIN books b ON b.id = d.product_id "
            "WHERE d.product_id IS NOT NULL AND b.id IS NULL"
        )
        orphans = cursor.fetchone()[0]
        if orphans:
            print(f"Skipping books foreign key: {orphans} order_details rows reference missing books")
        else:
            changes.append(
                "ALTER TABLE order_details ADD FOREIGN KEY (product_id) REFERENCES books(id) ON DELETE SET NULL"
            )
    return changes


def main():
    apply = "--apply" in sys.argv[1:]
    conn = mysql.connector.connect(**get_mysql_config())
    try:
        cursor = conn.cursor()
        changes = pending_changes(cursor)
        for statement in changes:
            print(statement)
            if apply:
                cursor.execute(statement)
        if not changes:
            print("Schema is up to date")
        elif not apply:
            print("\nDry run only. Re-run with --apply to execute.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

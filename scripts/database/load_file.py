# ==================================================================================
# SCRIPT: Load CSV Files into MySQL Source Tables
# ==================================================================================
# Purpose:
#   - Load structured data from CSV files into MySQL source tables.
#   - These tables serve as dimension or lookup tables for the data pipeline.
#
# Source:
#   - CSV files located in the 'data/' directory:
#     * customers.csv
#     * payment_method.csv
#
# Target MySQL Tables: customers, payment_methods
#
# Notes:
#   - Make sure the MySQL server is running and accessible.
#   - Ensure table schemas in MySQL match the structure of the CSV files.
#   - Enable 'local_infile' on both server and client sides.
# ==================================================================================

import sys
from pathlib import Path

import mysql.connector
from mysql.connector import errorcode

BASE_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(BASE_DIR))

from scripts.utils import get_mysql_config


def connect_database(user, password, host, database, port=3306, allow_local_infile=True):
    """Connect to MySQL database."""
    try:
        conn = mysql.connector.connect(
            user=user,
            password=password,
            host=host,
            database=database,
            port=port,
            allow_local_infile=allow_local_infile
        )
    except mysql.connector.Error as err:
        if err.errno == errorcode.ER_ACCESS_DENIED_ERROR:
            print("Something is wrong with your username and password")
        elif err.errno == errorcode.ER_BAD_DB_ERROR:
            print("Database does not exist.")
        else:
            print(err)
        sys.exit(1)
    else:
        print("Connect to database successfully!")
        return conn
    
def detect_line_ending(csv_path):
    """Return the SQL escape for the line ending used by the CSV file."""
    with open(csv_path, "rb") as f:
        return "\\r\\n" if f.readline().endswith(b"\r\n") else "\\n"


def load_data_to_table(cursor, table_name, csv_path, columns, nullable=()):
    """Upsert a CSV file into a table.

    Rows go through a temporary table because LOAD DATA ... REPLACE deletes the
    existing parent rows, which cascades to orders and order_details.

    Args:
        cursor: MySQL cursor
        table_name: Target table name
        csv_path: Path to CSV file
        columns: Column names in CSV order. The first one is the primary key.
        nullable: Columns where an empty value or the text 'null' means NULL.
    """
    csv_path_str = csv_path.replace("\\", "/")

    line_ending = detect_line_ending(csv_path)
    staging = f"stg_{table_name}"
    fields = ", ".join(f"@{c}" if c in nullable else f"`{c}`" for c in columns)
    set_clause = ", ".join(f"`{c}` = NULLIF(NULLIF(TRIM(@{c}), ''), 'null')" for c in nullable)
    column_list = ", ".join(f"`{c}`" for c in columns)
    updates = ", ".join(f"`{c}` = VALUES(`{c}`)" for c in columns[1:])

    load_query = f"""
        LOAD DATA LOCAL INFILE '{csv_path_str}'
        INTO TABLE `{staging}`
        FIELDS TERMINATED BY ','
        ENCLOSED BY '"'
        LINES TERMINATED BY '{line_ending}'
        IGNORE 1 ROWS
        ({fields})
        {"SET " + set_clause if set_clause else ""}
    """

    try:
        cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS `{staging}`")
        cursor.execute(f"CREATE TEMPORARY TABLE `{staging}` LIKE `{table_name}`")
        cursor.execute(load_query)
        cursor.execute(
            f"INSERT INTO `{table_name}` ({column_list}) "
            f"SELECT {column_list} FROM `{staging}` "
            f"ON DUPLICATE KEY UPDATE {updates}"
        )
        cursor.execute(f"DROP TEMPORARY TABLE `{staging}`")
    except mysql.connector.Error as err:
        print(f"Error loading data to {table_name}: {err.msg}")
        raise
    else:
        print(f"Data loaded into {table_name} from {csv_path}")

def main():
    # Configuration to connect to MySQL database
    mysql_config = get_mysql_config()

    conn = connect_database(**mysql_config)
    cursor = conn.cursor()

    # Load customers.csv: id,name,phone_number,tier,updated_at -> customers table
    # Column names match exactly, but specify them explicitly for clarity
    print("Loading customers data...")
    load_data_to_table(
        cursor, 
        'customers', 
        str(BASE_DIR / 'data' / 'customers.csv'),
        columns=['id', 'name', 'phone_number', 'tier', 'updated_at']
    )
    conn.commit()
    print("Loaded customers data")
    
    # Load payment_method.csv: id,method_name,bank -> payment_method table
    # Column names match exactly, but specify them explicitly for clarity
    print("\nLoading payment methods data...")
    load_data_to_table(
        cursor, 
        'payment_method', 
        str(BASE_DIR / 'data' / 'payment_method.csv'),
        columns=['id', 'method_name', 'bank'],
        nullable=('bank',)
    )
    conn.commit()
    print("Loaded payment methods data")

    print("\nAll data loaded successfully!")
    cursor.close()
    conn.close()


if __name__ == "__main__":
    main()

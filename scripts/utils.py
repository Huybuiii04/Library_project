"""
Utility functions for the project
"""

import os

def get_mysql_config():
    """Get MySQL connection configuration"""
    return {
        'user': os.getenv('MYSQL_USER', 'admin'),
        'password': os.getenv('MYSQL_PASSWORD', 'admin'),
        'host': os.getenv('MYSQL_HOST', 'localhost'),
        'database': os.getenv('MYSQL_DATABASE', 'project_db'),
        'port': int(os.getenv('MYSQL_PORT', 3306)),
        'allow_local_infile': True
    }

def check_minio_has_data(bucket, prefix) -> bool:
    from minio import Minio

    client = Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "admin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "admin123"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true"
    )

    return any(True for _ in client.list_objects(bucket, prefix=prefix, recursive=True))

"""
Utility functions for the project
"""

import os
from pathlib import Path


def load_dotenv():
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return

    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_dotenv()


def require_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is required")
    return value

def get_mysql_config():
    """Get MySQL connection configuration"""
    return {
        'user': require_env('MYSQL_USER'),
        'password': require_env('MYSQL_PASSWORD'),
        'host': os.getenv('MYSQL_HOST', 'localhost'),
        'database': os.getenv('MYSQL_DATABASE', 'project_db'),
        'port': int(os.getenv('MYSQL_PORT', 3306)),
        'allow_local_infile': True
    }

def check_minio_has_data(bucket, prefix) -> bool:
    from minio import Minio

    client = Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY") or require_env("MINIO_ROOT_USER"),
        secret_key=os.getenv("MINIO_SECRET_KEY") or require_env("MINIO_ROOT_PASSWORD"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true"
    )

    return any(True for _ in client.list_objects(bucket, prefix=prefix, recursive=True))

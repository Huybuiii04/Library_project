# Open Library Crawler

Script để crawl dữ liệu từ Open Library API và lưu vào MySQL database.

## Cấu trúc files

Files trong thư mục `scripts/crawl-data/`:

- `crawl_openlibrary.py` - Main crawler script
- `checkpoint.py` - Checkpoint management để resume crawl
- `db_helper.py` - MySQL database helper functions

File chung cho toàn project:

- `requirements.txt` - Python dependencies (ở root project)

## Chạy trực tiếp (không dùng Airflow)

```bash
# Install dependencies (requirements.txt ở root project)
pip install -r requirements.txt

# Set environment variables
export MYSQL_HOST=localhost
export MYSQL_PORT=3306
export MYSQL_USER=admin
export MYSQL_PASSWORD=<your-password>
export MYSQL_DATABASE=project_db

# Run crawler
python crawl_openlibrary.py
```

## Chạy với Airflow

Script đã được tích hợp vào Airflow DAG tại `airflow/dags/openlibrary_dag.py`

Airflow chạy trong Docker. `docker-compose.yml` truyền sẵn `MYSQL_HOST=mysql`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE`, `MYSQL_PORT=3306` vào `airflow-webserver` và `airflow-scheduler`.

### Truy cập Airflow UI
- URL: http://localhost:8082
- Username: admin
- Password: `<AIRFLOW_PASSWORD>`

### Cài đặt dependencies trong Airflow

`docker-compose.yml` cài `/opt/requirements.txt` khi start `airflow-webserver` và `airflow-scheduler`; không cần cài local cho Airflow.

### Kích hoạt DAG

1. Vào Airflow UI: http://localhost:8082
2. Tìm DAG tên `openlibrary_crawler`
3. Toggle ON để enable DAG
4. Click "Trigger DAG" để chạy ngay

## Database Schema

```sql
CREATE TABLE books (
    id INT AUTO_INCREMENT PRIMARY KEY,
    work_key VARCHAR(50) UNIQUE,
    title TEXT,
    author_name TEXT,
    author_key TEXT,
    first_publish_year INT,
    isbn TEXT,
    language TEXT,
    subject TEXT,
    publisher TEXT,
    number_of_pages INT,
    cover_id VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Checkpoint System

- Checkpoint file: `checkpoints/openlibrary_checkpoint.txt`
- Tự động lưu offset sau mỗi batch
- Resume từ offset cuối cùng khi restart giữa chừng; crawl xong thì reset về 0 cho lần chạy sau

## Configuration

Trong `scripts/crawl-data/crawl_openlibrary.py`:

- `LIMIT = 100` - Records per API request
- `OPENLIBRARY_TOTAL_RECORDS` (env) - Total records to crawl, 10000 in Docker
- `CONCURRENCY = 4` - Concurrent requests
- `MAX_BATCH_SIZE = 500` - Insert to DB every 500 records
- `REQUEST_DELAY = 1.5` - Delay between requests (seconds)

## MySQL Connection

Environment variables:
- `MYSQL_HOST` (default: 'mysql')
- `MYSQL_PORT` (default: 3306)
- `MYSQL_USER` (required)
- `MYSQL_PASSWORD` (required)
- `MYSQL_DATABASE` (default: `project_db`)

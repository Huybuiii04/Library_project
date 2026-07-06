# Library Project - Batch ETL va Realtime CDC Pipeline

Project nay minh hoa mot he thong data engineering gom 2 luong doc lap:

1. **Batch ETL**: MySQL -> Spark -> MinIO theo Bronze/Silver/Gold.
2. **Realtime CDC**: MySQL binlog -> Debezium -> Kafka -> Python consumers -> Redis -> Kafka `order_final`.

Batch dung de tao data warehouse. Realtime CDC dung de bat order moi gan realtime.

---

## Muc Luc

- [Mental Model](#mental-model)
- [Thanh Phan He Thong](#thanh-phan-he-thong)
- [Kien Truc Tong Quan](#kien-truc-tong-quan)
- [Cau Truc Thu Muc](#cau-truc-thu-muc)
- [Cach Chay Tu Dau](#cach-chay-tu-dau)
- [Batch ETL Pipeline](#batch-etl-pipeline)
- [Realtime CDC Pipeline](#realtime-cdc-pipeline)
- [DBeaver va UI](#dbeaver-va-ui)
- [Kiem Tra Va Debug](#kiem-tra-va-debug)
- [Reset Du Lieu](#reset-du-lieu)
- [Loi Thuong Gap](#loi-thuong-gap)

---

## Mental Model

Ngan gon:

```txt
MySQL = source database
Airflow = scheduler crawl books
Debezium = doc MySQL binlog
Kafka = event bus
Python consumers = xu ly realtime logic
Redis = state tam + dedup
Spark = batch transform engine
MinIO = data lake luu Parquet
Bronze = raw
Silver = cleaned
Gold = analytics/star schema
```

Batch flow:

```txt
MySQL -> Spark Bronze -> Spark Silver -> Spark Gold -> MinIO
```

Realtime flow:

```txt
MySQL binlog -> Debezium -> Kafka CDC topics -> Python consumers -> Redis -> Kafka order_final
```

Batch va realtime **khong can chay cung luc**.

Neu muon CDC bat dung order moi:

```txt
Start Debezium + consumers truoc -> generate/insert orders sau
```

---

## Thanh Phan He Thong

| Component | Container | Port | Vai tro |
| --- | --- | --- | --- |
| MySQL | `mysql-db` | `3306` | Source database |
| Zookeeper | `zookeeper` | `2181` | Kafka coordination |
| Kafka broker 1 | `kafka-broker` | `9092`, `9093` | Kafka broker |
| Kafka broker 2 | `kafka-broker-2` | `9094`, `9095` | Kafka broker |
| Kafka Connect | `kafka-connect` | `8083` | Chay Debezium connector |
| Redis | `redis-cache` | `6379` | Cache + dedup realtime |
| MinIO | `minio-storage` | `9000`, `9001` | S3-compatible data lake |
| Spark master | `spark-master` | `7077`, `8080` | Spark cluster master |
| Spark worker | `spark-worker` | `8081` | Spark executor worker |
| Airflow webserver | `airflow-webserver` | `8082` | Airflow UI |
| Airflow scheduler | `airflow-scheduler` | - | Schedule DAG |
| Kafka UI | `kafka-ui` | `8084` | Xem Kafka topics |

---

## Kien Truc Tong Quan

```txt
                       +------------------+
                       |      MySQL       |
                       | project_db       |
                       | books            |
                       | customers        |
                       | payment_method   |
                       | orders           |
                       | order_details    |
                       +--------+---------+
                                |
             +------------------+------------------+
             |                                     |
             v                                     v
   +---------------------+              +---------------------+
   | Batch ETL           |              | Realtime CDC        |
   | Spark JDBC          |              | Debezium            |
   +----------+----------+              +----------+----------+
              |                                    |
              v                                    v
   +---------------------+              +---------------------+
   | MinIO               |              | Kafka topics        |
   | bronze              |              | mysql.project_db.*  |
   | silver              |              +----------+----------+
   | gold                |                         |
   +---------------------+                         v
                                      +------------------------+
                                      | Python consumers       |
                                      | order.py               |
                                      | order_details.py       |
                                      +-----------+------------+
                                                  |
                                                  v
                                      +------------------------+
                                      | Redis                  |
                                      | order_info:*           |
                                      | ordered_products:*     |
                                      | order_status:*         |
                                      +-----------+------------+
                                                  |
                                                  v
                                      +------------------------+
                                      | Kafka order_final      |
                                      +------------------------+
```

---

## Cau Truc Thu Muc

```txt
.
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── data/
│   ├── customers.csv
│   └── payment_method.csv
├── init-scripts/
│   ├── 01_init.sql
│   └── run.md
├── airflow/
│   └── dags/
│       └── openlibrary_dag.py
├── scripts/
│   ├── crawl-data/
│   │   ├── crawl_openlibrary.py
│   │   ├── db_helper.py
│   │   └── checkpoint.py
│   ├── database/
│   │   ├── load_file.py
│   │   └── generate_orders.py
│   ├── batch/
│   │   ├── bronze_layer.py
│   │   ├── silver_layer.py
│   │   └── gold_layer.py
│   ├── real-time/
│   │   ├── mysql-src-connector.json
│   │   ├── kafka_handler.py
│   │   ├── order.py
│   │   └── order_details.py
│   └── utils.py
├── tests/
│   └── test_regressions.py
├── logs/
└── checkpoints/
```

---

## Cach Chay Tu Dau

Tat ca command ben duoi chay trong PowerShell tai root project:

```powershell
cd D:\Data\Library_project
```

### 1. Cai Python dependencies

```powershell
python -m pip install -r requirements.txt
```

### 2. Start Docker stack

```powershell
docker compose up -d
```

Check:

```powershell
docker compose ps
```

### 3. Check Kafka Connect

```powershell
curl.exe http://localhost:8083/connectors
```

Neu chua co connector:

```powershell
curl.exe -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@scripts/real-time/mysql-src-connector.json"
```

Check status:

```powershell
curl.exe http://localhost:8083/connectors/mysql-source-connector/status
```

Phai thay:

```txt
connector RUNNING
```

### 4. Cap quyen MySQL cho Debezium

Chay lenh nay neu connector bi loi privilege:

```powershell
docker exec mysql-db mysql -uroot -padmin -e "GRANT RELOAD, FLUSH_TABLES, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'admin'@'%'; FLUSH PRIVILEGES;"
```

Restart connector:

```powershell
curl.exe -X POST http://localhost:8083/connectors/mysql-source-connector/restart
```

### 5. Load customers va payment methods

```powershell
$env:MYSQL_HOST='localhost'
python scripts/database/load_file.py
```

### 6. Crawl/load books

Airflow DAG:

```powershell
docker exec -it airflow-webserver airflow dags trigger openlibrary_crawler
```

Quan trong:
- Neu `openlibrary.org` bi timeout, khong co data sach that.
- Project hien tai mac dinh **khong force offline** de tranh ghi `Offline Book ...` gia.
- Neu muon test offline, set `OPENLIBRARY_FORCE_OFFLINE=true` trong `.env` roi restart Airflow.

Test OpenLibrary tu container:

```powershell
docker exec airflow-webserver python -c "import urllib.request; print(urllib.request.urlopen('https://openlibrary.org/search.json?q=fiction&limit=1&offset=0', timeout=20).status)"
```

Neu tra `200`, co the crawl data that.

### 7. Generate orders

Chi generate sau khi `books`, `customers`, `payment_method` da co data.

```powershell
$env:MYSQL_HOST='localhost'
$env:MAX_ORDERS='1000'
$env:ORDER_SLEEP_SECONDS='0'
python scripts/database/generate_orders.py
```

Check MySQL:

```powershell
docker exec mysql-db mysql -uadmin -padmin project_db -e "SELECT COUNT(*) AS books FROM books; SELECT COUNT(*) AS customers FROM customers; SELECT COUNT(*) AS payment_method FROM payment_method; SELECT COUNT(*) AS orders FROM orders; SELECT COUNT(*) AS order_details FROM order_details;"
```

### 8. Run batch ETL

Khong chay batch bang `python scripts/batch/*.py` tren Windows.

Chay trong Spark container:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/bronze_layer.py
```

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/silver_layer.py
```

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/gold_layer.py
```

### 9. Run realtime consumers

Mo terminal PowerShell 1:

```powershell
$env:KAFKA_BOOTSTRAP='localhost:9093,localhost:9095'
$env:REDIS_HOST='localhost'
python scripts/real-time/order.py
```

Mo terminal PowerShell 2:

```powershell
$env:KAFKA_BOOTSTRAP='localhost:9093,localhost:9095'
$env:REDIS_HOST='localhost'
python scripts/real-time/order_details.py
```

Neu dung CMD, dung `set`, khong dung `$env`:

```cmd
set KAFKA_BOOTSTRAP=localhost:9093,localhost:9095
set REDIS_HOST=localhost
python scripts/real-time/order_details.py
```

### 10. Test realtime bang order moi

Sau khi Debezium va consumers da chay, insert order moi:

```powershell
docker exec mysql-db mysql -uadmin -padmin project_db -e "SET @oid=UUID(); INSERT INTO orders (id, timestamp, customer_id, store_id, payment_method_id, num_products) VALUES (@oid, NOW(), 1, 1, 1, 2); INSERT INTO order_details (order_id, product_id, quantity, subtotal, is_suggestion) VALUES (@oid, 1, 1, 13.82, false), (@oid, 2, 2, 27.66, false); SELECT @oid AS test_order_id;"
```

Check output:

```powershell
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic order_final --time -1
```

Xem messages:

```powershell
docker exec kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic order_final --from-beginning --max-messages 5
```

---

## Batch ETL Pipeline

Batch ETL xu ly du lieu theo lo. No doc MySQL tai mot thoi diem va ghi data lake tren MinIO.

### Source tables

```txt
books
customers
payment_method
orders
order_details
```

### Bronze Layer

File:

```txt
scripts/batch/bronze_layer.py
```

Input:

```txt
MySQL
```

Output:

```txt
s3a://bronze/orders
s3a://bronze/order_details
s3a://bronze/customers
s3a://bronze/payment_method
s3a://bronze/books
```

Vai tro:
- Copy raw data tu MySQL sang MinIO.
- Them metadata:

```txt
bronze_ingestion_time
bronze_source
month
```

### Silver Layer

File:

```txt
scripts/batch/silver_layer.py
```

Input:

```txt
s3a://bronze/...
```

Output:

```txt
s3a://silver/orders
s3a://silver/order_details
s3a://silver/customers
s3a://silver/payment_method
```

Vai tro:
- Dedupe.
- Clean schema.
- Rename ID cho ro nghia.
- Giu `quantity` va `subtotal` that.

Schema quan trong:

```txt
orders.id -> orders.order_id
customers.id -> customers.customer_id
payment_method.id -> payment_method.payment_method_id
order_details.id -> order_details.order_detail_id
```

### Gold Layer

File:

```txt
scripts/batch/gold_layer.py
```

Output dimensions:

```txt
s3a://gold/dimensions/dim_customer
s3a://gold/dimensions/dim_payment_method
s3a://gold/dimensions/dim_product
s3a://gold/dimensions/dim_date
```

Output facts:

```txt
s3a://gold/facts/fact_orders
s3a://gold/facts/fact_order_products
```

`fact_orders` gom theo order:

```txt
order_id
customer_id
payment_method_id
order_date_id
product_count
expected_products
quantity_ordered
order_status
created_timestamp
fact_created_at
```

`total_amount` tinh tu:

```txt
sum(order_details.subtotal)
```

`quantity_ordered` tinh tu:

```txt
sum(order_details.quantity)
```

---

## Realtime CDC Pipeline

Realtime CDC bat thay doi moi tu MySQL.

```txt
MySQL binlog -> Debezium -> Kafka -> Python consumers -> Redis -> Kafka order_final
```

### Can chay cung luc cai gi?

De bat CDC dung, can chay:

```txt
MySQL
Kafka
Kafka Connect / Debezium connector
Redis
order.py
order_details.py
```

Batch khong can chay cung realtime.

Thu tu dung:

```txt
Start Debezium + consumers truoc -> generate/insert orders sau
```

### Debezium lam gi?

Debezium doc MySQL binlog.

Connector:

```txt
mysql-source-connector
```

Config:

```txt
scripts/real-time/mysql-src-connector.json
```

No doc 2 tables:

```txt
project_db.orders
project_db.order_details
```

Va ghi ra Kafka topics:

```txt
mysql.project_db.orders
mysql.project_db.order_details
```

### Debezium message

Message co dang:

```json
{
  "payload": {
    "before": null,
    "after": {
      "id": "order-id",
      "customer_id": 1,
      "payment_method_id": 1,
      "num_products": 2
    },
    "op": "c"
  }
}
```

`op`:

```txt
c = create/insert
u = update
r = snapshot/read
```

### `order.py`

Consumes:

```txt
mysql.project_db.orders
```

Consumer group:

```txt
order_info_tracker
```

Vai tro:
- Doc order metadata.
- Luu Redis hash:

```txt
order_info:{order_id}
```

Gia tri:

```txt
customer_id
payment_method_id
num_products
```

`order.py` khong emit `order_final`.

### `order_details.py`

Consumes:

```txt
mysql.project_db.order_details
```

Consumer group:

```txt
order_products_tracker
```

Vai tro:
- Doc product trong order.
- Add product vao Redis set:

```txt
ordered_products:{order_id}
```

Sau moi product, check:

```txt
len(ordered_products:{order_id}) == order_info:{order_id}.num_products
```

Neu bang nhau, order complete.

### Redis keys

```txt
order_info:{order_id}
ordered_products:{order_id}
order_status:{order_id}
```

`order_status:{order_id}` dung de dedup:

```txt
emitting
completed
```

Flow dedup:

```txt
SETNX order_status:{order_id} emitting
send order_final
set order_status:{order_id} completed
```

Neu worker khac thay key da ton tai, no khong emit nua.

### `order_final`

Topic output:

```txt
order_final
```

Message mau:

```json
{
  "order_id": "69339232-7905-11f1-a1f4-7a7e11b212fe",
  "customer_id": "1",
  "payment_method_id": "1",
  "product_ids": ["1", "2"]
}
```

No nghia la:

```txt
Order nay da du order metadata va du product details.
```

---

## DBeaver Va UI

### DBeaver - MySQL

Config:

```txt
Database: MySQL
Host: localhost
Port: 3306
Database: project_db
Username: admin
Password: admin
```

Tables thay trong DBeaver:

```txt
books
customers
payment_method
orders
order_details
```

SQL hay dung:

```sql
SHOW TABLES;
SELECT COUNT(*) FROM books;
SELECT COUNT(*) FROM customers;
SELECT COUNT(*) FROM payment_method;
SELECT COUNT(*) FROM orders;
SELECT COUNT(*) FROM order_details;
```

Luu y:
- Bronze/Silver/Gold khong nam trong MySQL.
- Chung la Parquet files tren MinIO.
- DBeaver MySQL khong thay `bronze`, `silver`, `gold`.

### MinIO UI

```txt
URL: http://localhost:9001
Username: admin
Password: admin123
```

Buckets:

```txt
bronze
silver
lookup-data
order-info
```

### Airflow UI

```txt
URL: http://localhost:8082
Username: admin
Password: admin
```

DAG:

```txt
openlibrary_crawler
```

### Kafka UI

```txt
URL: http://localhost:8084
```

### Spark UI

```txt
URL: http://localhost:8080
```

---

## Kiem Tra Va Debug

### Check services

```powershell
docker compose ps
```

### Check connector

```powershell
curl.exe http://localhost:8083/connectors/mysql-source-connector/status
```

### Check Kafka topics

```powershell
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

### Check Kafka offsets

```powershell
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mysql.project_db.orders --time -1
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mysql.project_db.order_details --time -1
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic order_final --time -1
```

### Consume `order_final`

```powershell
docker exec kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic order_final --from-beginning --max-messages 5
```

### Check Redis

```powershell
docker exec redis-cache redis-cli -n 1 KEYS "order_info:*"
docker exec redis-cache redis-cli -n 1 KEYS "ordered_products:*"
docker exec redis-cache redis-cli -n 1 KEYS "order_status:*"
```

### Check MySQL counts

```powershell
docker exec mysql-db mysql -uadmin -padmin project_db -e "SELECT COUNT(*) AS books FROM books; SELECT COUNT(*) AS customers FROM customers; SELECT COUNT(*) AS payment_method FROM payment_method; SELECT COUNT(*) AS orders FROM orders; SELECT COUNT(*) AS order_details FROM order_details;"
```

### Run tests

```powershell
python -m pytest tests
```

---

## Reset Du Lieu

### Reset MySQL transactional tables

Lenh nay xoa `orders`, `order_details`, `books`.

```powershell
docker exec mysql-db mysql -uadmin -padmin project_db -e "SET FOREIGN_KEY_CHECKS=0; TRUNCATE TABLE order_details; TRUNCATE TABLE orders; TRUNCATE TABLE books; SET FOREIGN_KEY_CHECKS=1;"
```

Xoa checkpoint crawler:

```powershell
Remove-Item -LiteralPath "checkpoints\openlibrary_checkpoint.txt" -Force -ErrorAction SilentlyContinue
```

### Reset Redis realtime state

```powershell
docker exec redis-cache redis-cli -n 1 FLUSHDB
```

### Reset Kafka realtime topics

Can can than. Lenh nay xoa topics.

```powershell
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic mysql.project_db.orders
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic mysql.project_db.order_details
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic order_final
```

Recreate connector:

```powershell
curl.exe -X DELETE http://localhost:8083/connectors/mysql-source-connector
curl.exe -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@scripts/real-time/mysql-src-connector.json"
```

---

## Loi Thuong Gap

### 1. Chay batch bang Python local bi loi Java/Hadoop

Sai:

```powershell
python scripts/batch/bronze_layer.py
```

Loi thuong gap:

```txt
UnsupportedOperationException: getSubject
winutils.exe not found
HADOOP_HOME unset
```

Dung:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/bronze_layer.py
```

### 2. PowerShell multiline dung sai ky tu

PowerShell khong dung `\` de xuong dong.

Sai:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/scripts/batch/bronze_layer.py
```

Dung:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 `
  /opt/scripts/batch/bronze_layer.py
```

Hoac 1 dong.

### 3. Ivy cache loi khi dung `--packages`

Loi:

```txt
/home/spark/.ivy2/cache/... No such file or directory
```

Fix:

```powershell
docker exec -u root spark-master sh -c "mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && chown -R spark:spark /home/spark/.ivy2"
```

### 4. S3A class not found

Loi:

```txt
Class org.apache.hadoop.fs.s3a.S3AFileSystem not found
```

Nguyen nhan: thieu `hadoop-aws` jar.

Fix: chay Spark voi `--packages`:

```powershell
--packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33
```

### 5. Debezium connector RUNNING nhung offsets bang 0

Check logs:

```powershell
docker logs kafka-connect --tail 200
```

Neu thay:

```txt
Access denied; you need RELOAD or FLUSH_TABLES privilege
```

Fix:

```powershell
docker exec mysql-db mysql -uroot -padmin -e "GRANT RELOAD, FLUSH_TABLES, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'admin'@'%'; FLUSH PRIVILEGES;"
curl.exe -X POST http://localhost:8083/connectors/mysql-source-connector/restart
```

### 6. `order_final` it hon `orders`

Realtime CDC phu hop order moi. Neu consumer start sau snapshot, Redis state co the khong reconstruct hoan hao historical orders.

Muon test sach:

```txt
Start Debezium + order.py + order_details.py truoc
Generate/insert orders sau
```

### 7. Mo terminal CMD nhung dung lenh PowerShell

PowerShell:

```powershell
$env:KAFKA_BOOTSTRAP='localhost:9093,localhost:9095'
```

CMD:

```cmd
set KAFKA_BOOTSTRAP=localhost:9093,localhost:9095
```

### 8. OpenLibrary ra timeout

Test:

```powershell
docker exec airflow-webserver python -c "import urllib.request; print(urllib.request.urlopen('https://openlibrary.org/search.json?q=fiction&limit=1&offset=0', timeout=20).status)"
```

Neu timeout, Docker/container khong ra duoc `openlibrary.org:443`. Can sua proxy/VPN/DNS Docker.

Neu bat `OPENLIBRARY_FORCE_OFFLINE=true`, data se co dang:

```txt
Offline Book 1
Offline Author 1
```

Neu muon data that, phai de:

```env
OPENLIBRARY_FORCE_OFFLINE=false
OPENLIBRARY_OFFLINE_FALLBACK=false
```

---

## Trang Thai Da Kiem Chung

Da verify trong qua trinh debug:

```txt
Silver Layer completed successfully
Gold Layer completed successfully
Kafka Connect connector RUNNING
Debezium privileges fixed
Kafka topics created
order_final has messages
pytest tests pass
```

Vi du offsets sau khi chay realtime:

```txt
mysql.project_db.orders:0:1001
mysql.project_db.order_details:0:1827
order_final:0:874
```

---

## Ghi Chu Quan Trong

- Batch va realtime la 2 pipeline rieng.
- Batch khong bat CDC.
- Realtime khong tao Gold warehouse.
- DBeaver chi xem MySQL source tables.
- MinIO chua Bronze/Silver/Gold Parquet.
- Muon CDC bat dung order moi: start Debezium + consumers truoc khi generate orders.
- Muon data sach that: Docker/host phai connect duoc OpenLibrary.

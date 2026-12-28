# RUNBOOK CMD - Chay Project Tu Dau Den Cuoi

File nay viet rieng cho **Windows CMD** (`cmd.exe`).

Neu ban dung PowerShell thi bien moi truong se khac. Trong CMD dung:

```cmd
set TEN_BIEN=gia_tri
```

Khong dung PowerShell syntax:

```powershell
$env:TEN_BIEN='gia_tri'
```

CMD cung khong dung backtick PowerShell. De don gian, tat ca lenh ben duoi de 1 dong.

---

## 0. Di Chuyen Vao Project

```cmd
cd /d D:\Data\Library_project
```

Dev defaults trong `.env` hien tai:

```cmd
set MYSQL_USER=admin
set MYSQL_PASSWORD=admin
set MYSQL_ROOT_PASSWORD=admin
set MYSQL_DATABASE=project_db
set MINIO_ROOT_USER=admin
set MINIO_ROOT_PASSWORD=<minio-password>
set AIRFLOW_USER=admin
set AIRFLOW_PASSWORD=admin
```

Neu mo CMD moi, block tren chi dung cho scripts local. Cac lenh `docker exec mysql...` ben duoi da viet truc tiep `admin/admin` de copy-paste khong phu thuoc bien CMD.

---

## 1. Cai Python Dependencies

```cmd
python -m pip install -r requirements.txt
```

Kiem tra nhanh:

```cmd
python -m pytest tests
```

Ket qua mong doi:

```txt
passed
```

---

## 2. Start Toan Bo Docker Services

Docker Compose doc `.env` tu project root. Neu chua co `.env`, copy `.env.example` va dien credentials truoc khi start:

```cmd
copy .env.example .env
```

Trong Docker:
- Airflow crawler dung `MYSQL_HOST=mysql` tu `docker-compose.yml`.
- Spark batch dung `MYSQL_HOST=mysql` va MinIO env tu `docker-compose.yml`.
- Local CMD scripts dung env trong shell, vi du `set MYSQL_HOST=localhost`.

```cmd
docker compose up -d
```

Check containers:

```cmd
docker compose ps
```

Can thay cac service chinh dang `Up`:

```txt
mysql-db
zookeeper
kafka-broker
kafka-broker-2
kafka-connect
redis-cache
minio-storage
spark-master
spark-worker
kafka-ui
```

---

## 3. Kiem Tra MySQL

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SHOW TABLES;"
```

Tables can co:

```txt
books
customers
payment_method
orders
order_details
```

Neu can khoi tao lai schema:

```cmd
docker exec -i mysql-db mysql -uadmin -padmin project_db < init-scripts\01_init.sql
```

---

## 4. Cap Quyen MySQL Cho Debezium CDC

Debezium can quyen doc binlog va lock/snapshot tables.

```cmd
docker exec mysql-db mysql -uroot -padmin -e "GRANT RELOAD, FLUSH_TABLES, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'admin'@'%'; FLUSH PRIVILEGES;"
```

Kiem tra grants:

```cmd
docker exec mysql-db mysql -uroot -padmin -e "SHOW GRANTS FOR 'admin'@'%';"
```

Can thay:

```txt
RELOAD
FLUSH_TABLES
REPLICATION CLIENT
REPLICATION SLAVE
```

---

## 5. Tao Hoac Kiem Tra Debezium Connector

Check connector list:

```cmd
curl http://localhost:8083/connectors
```

Neu chua co `mysql-source-connector`, tao connector:

```cmd
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@scripts/real-time/mysql-src-connector.json"
```

Check status:

```cmd
curl http://localhost:8083/connectors/mysql-source-connector/status
```

Ket qua mong doi:

```txt
connector state RUNNING
```

Neu connector bi loi, restart:

```cmd
curl -X POST http://localhost:8083/connectors/mysql-source-connector/restart
```

Xem logs neu van loi:

```cmd
docker logs kafka-connect --tail 200
```

---

## 6. Load Lookup Data Vao MySQL

Load `customers.csv` va `payment_method.csv`.

CMD:

```cmd
set MYSQL_HOST=localhost
python scripts\database\load_file.py
```

Check counts:

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SELECT COUNT(*) AS customers FROM customers; SELECT COUNT(*) AS payment_method FROM payment_method;"
```

Ket qua mong doi:

```txt
customers = 1000000
payment_method = 12
```

---

## 7. Load Books

Books duoc crawl boi Airflow DAG `openlibrary_crawler`.

### 7.1 Kiem Tra OpenLibrary Co Ket Noi Duoc Khong

```cmd
docker exec airflow-webserver python -c "import urllib.request; print(urllib.request.urlopen('https://openlibrary.org/search.json?q=fiction&limit=1&offset=0', timeout=20).status)"
```

Neu tra `200`, co the crawl data that.

Neu timeout, Docker/container khong ra duoc `openlibrary.org:443`. Can sua proxy/VPN/DNS neu muon data that.

### 7.2 Chay Airflow DAG

```cmd
docker exec -it airflow-webserver airflow dags trigger openlibrary_crawler
```

Xem Airflow UI:

```txt
http://localhost:8082
admin / admin
```

### 7.3 Check Books

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SELECT COUNT(*) AS books FROM books; SELECT id, work_key, title, author_name, first_publish_year, unit_price FROM books LIMIT 10;"
```

Sau do restart Airflow:

```cmd
docker compose up -d airflow-webserver airflow-scheduler
```

---

## 8. Generate Orders

Chi chay sau khi `books`, `customers`, `payment_method` da co data.

Generate 1000 orders nhanh:

```cmd
set MYSQL_HOST=localhost
set MAX_ORDERS=1000
set ORDER_SLEEP_SECONDS=0
python scripts\database\generate_orders.py
```

Check source counts:

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SELECT COUNT(*) AS books FROM books; SELECT COUNT(*) AS customers FROM customers; SELECT COUNT(*) AS payment_method FROM payment_method; SELECT COUNT(*) AS orders FROM orders; SELECT COUNT(*) AS order_details FROM order_details;"
```

---

## 9. Run Batch ETL Bronze/Silver/Gold

Quan trong: **khong chay batch bang Python local tren Windows**.

Sai:

```cmd
python scripts\batch\bronze_layer.py
```

Dung: chay trong `spark-master` bang `spark-submit`.

### 9.1 Fix Ivy Cache Neu Can

Chay 1 lan neu gap loi `/home/spark/.ivy2/cache ... No such file or directory`:

```cmd
docker exec -u root spark-master sh -c "mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && chown -R spark:spark /home/spark/.ivy2"
```

### 9.2 Bronze

```cmd
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/bronze_layer.py
```

Output:

```txt
s3a://bronze/orders
s3a://bronze/order_details
s3a://bronze/customers
s3a://bronze/payment_method
s3a://bronze/books
```

### 9.3 Silver

```cmd
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/silver_layer.py
```

Output:

```txt
s3a://silver/orders
s3a://silver/order_details
s3a://silver/customers
s3a://silver/payment_method
```

### 9.4 Gold

```cmd
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/gold_layer.py
```

Output:

```txt
s3a://gold/dimensions/dim_customer
s3a://gold/dimensions/dim_payment_method
s3a://gold/dimensions/dim_product
s3a://gold/dimensions/dim_date
s3a://gold/facts/fact_orders
s3a://gold/facts/fact_order_products
```

---

## 10. Run Realtime CDC Consumers

De realtime CDC bat dung nhat:

```txt
Start Debezium + consumers truoc -> generate/insert orders sau
```

Batch khong can chay cung realtime.

### 10.1 Terminal CMD 1 - order.py

Mo CMD moi:

```cmd
cd /d D:\Data\Library_project
set KAFKA_BOOTSTRAP=127.0.0.1:9093,127.0.0.1:9095
set REDIS_HOST=localhost
python scripts\real-time\order.py
```

`order.py` doc:

```txt
mysql.project_db.orders
```

Va ghi Redis:

```txt
order_info:{order_id}
```

### 10.2 Terminal CMD 2 - order_details.py

Mo CMD moi:

```cmd
cd /d D:\Data\Library_project
set KAFKA_BOOTSTRAP=127.0.0.1:9093,127.0.0.1:9095
set REDIS_HOST=localhost
python scripts\real-time\order_details.py
```

`order_details.py` doc:

```txt
mysql.project_db.order_details
```

Va ghi Redis:

```txt
ordered_products:{order_id}
order_status:{order_id}
```

Khi order du product, no produce vao Kafka topic:

```txt
order_final
```

### 10.3 Terminal CMD 3 - Generate Orders Sau Khi Consumers Da Chay

```cmd
cd /d D:\Data\Library_project
set MYSQL_HOST=localhost
set MAX_ORDERS=100
set ORDER_SLEEP_SECONDS=0
python scripts\database\generate_orders.py
```

---

## 11. Test Realtime Bang 1 Order Moi

Neu khong muon chay generate bulk, insert 1 order test:

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SET @oid=UUID(); INSERT INTO orders (id, timestamp, customer_id, store_id, payment_method_id, num_products) VALUES (@oid, NOW(), 1, 1, 1, 2); INSERT INTO order_details (order_id, product_id, quantity, subtotal, is_suggestion) VALUES (@oid, 1, 1, 13.82, false), (@oid, 2, 2, 27.66, false); SELECT @oid AS test_order_id;"
```

Check `order_final` offset:

```cmd
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic order_final --time -1
```

Xem messages:

```cmd
docker exec kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic order_final --from-beginning --max-messages 5
```

---

## 12. Verify Kafka Topics Va Offsets

List topics:

```cmd
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

Expected topics:

```txt
mysql.project_db.orders
mysql.project_db.order_details
order_final
schemahistory.project_db
connect-configs
connect-offsets
connect-status
__consumer_offsets
```

Offsets:

```cmd
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mysql.project_db.orders --time -1
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mysql.project_db.order_details --time -1
docker exec kafka-broker kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic order_final --time -1
```

---

## 13. Verify Redis State

```cmd
docker exec redis-cache redis-cli -n 1 KEYS "order_info:*"
docker exec redis-cache redis-cli -n 1 KEYS "ordered_products:*"
docker exec redis-cache redis-cli -n 1 KEYS "order_status:*"
```

Sau khi order complete, cac key duoc giu 8 ngay de xu ly order bi sua. `order_status:*` co dang `completed:<hash>`.

---

## 14. Xem Bang Trong DBeaver

Ket noi MySQL:

```txt
Database: MySQL
Host: localhost
Port: 3306
Database: project_db
Username: admin
Password: admin
```

Tables:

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
SELECT * FROM books LIMIT 100;
SELECT * FROM customers LIMIT 100;
SELECT * FROM payment_method;
SELECT * FROM orders LIMIT 100;
SELECT * FROM order_details LIMIT 100;
```

Luu y: DBeaver MySQL khong xem truc tiep Bronze/Silver/Gold vi cac layer do la Parquet tren MinIO.

---

## 15. Xem MinIO Bronze/Silver/Gold

MinIO UI:

```txt
http://localhost:9001
admin / <minio-password>
```

Buckets:

```txt
bronze
silver
gold
```

Paths:

```txt
bronze/orders
bronze/order_details
bronze/customers
bronze/payment_method
bronze/books

silver/orders
silver/order_details
silver/customers
silver/payment_method

gold/dimensions/dim_customer
gold/dimensions/dim_payment_method
gold/dimensions/dim_product
gold/dimensions/dim_date
gold/facts/fact_orders
gold/facts/fact_order_products
```

---

## 16. Reset Du Lieu

### 16.1 Reset MySQL books/orders

```cmd
docker exec mysql-db mysql -uadmin -padmin project_db -e "SET FOREIGN_KEY_CHECKS=0; TRUNCATE TABLE order_details; TRUNCATE TABLE orders; TRUNCATE TABLE books; SET FOREIGN_KEY_CHECKS=1;"
```

Xoa checkpoint crawler:

```cmd
del /f /q checkpoints\openlibrary_checkpoint.txt
```

Neu file khong ton tai, CMD co the bao loi, bo qua duoc.

### 16.2 Reset Redis realtime state

```cmd
docker exec redis-cache redis-cli -n 1 FLUSHDB
```

### 16.3 Reset Kafka realtime topics

Can than: xoa topics.

```cmd
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic mysql.project_db.orders
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic mysql.project_db.order_details
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --delete --topic order_final
```

Recreate connector:

```cmd
curl -X DELETE http://localhost:8083/connectors/mysql-source-connector
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@scripts/real-time/mysql-src-connector.json"
```

---

## 17. Loi Thuong Gap

### 17.1 CMD Bao Loi Khi Dung `$env:`

Sai trong CMD:

```cmd
$env:KAFKA_BOOTSTRAP='127.0.0.1:9093,127.0.0.1:9095'
```

Dung trong CMD:

```cmd
set KAFKA_BOOTSTRAP=127.0.0.1:9093,127.0.0.1:9095
```

### 17.2 PowerShell Multiline Khac CMD

Trong CMD, nen copy lenh 1 dong. Dung runbook nay da viet 1 dong de tranh loi.

### 17.3 Debezium Offsets Bang 0

Check logs:

```cmd
docker logs kafka-connect --tail 200
```

Neu thay:

```txt
Access denied; you need RELOAD or FLUSH_TABLES privilege
```

Fix:

```cmd
docker exec mysql-db mysql -uroot -padmin -e "GRANT RELOAD, FLUSH_TABLES, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'admin'@'%'; FLUSH PRIVILEGES;"
curl -X POST http://localhost:8083/connectors/mysql-source-connector/restart
```

### 17.4 Spark Bao S3A Class Not Found

Loi:

```txt
Class org.apache.hadoop.fs.s3a.S3AFileSystem not found
```

Fix: chay Spark voi packages:

```cmd
--packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33
```

### 17.5 Ivy Cache Loi

Loi:

```txt
/home/spark/.ivy2/cache/resolved-...xml No such file or directory
```

Fix:

```cmd
docker exec -u root spark-master sh -c "mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && chown -R spark:spark /home/spark/.ivy2"
```

### 17.6 OpenLibrary Timeout

Test:

```cmd
docker exec airflow-webserver python -c "import urllib.request; print(urllib.request.urlopen('https://openlibrary.org/search.json?q=fiction&limit=1&offset=0', timeout=20).status)"
```

Neu timeout, Docker/container khong ra duoc OpenLibrary. Muon data sach that phai sua network/proxy/VPN.

### 17.7 `order_final` It Hon `orders`

Realtime CDC phu hop data moi. Neu consumers start sau snapshot, Redis state co the khong reconstruct du historical orders.

Dung thu tu:

```txt
Start Debezium + order.py + order_details.py -> generate orders sau
```

---

## 18. Quick Command Checklist CMD

```cmd
cd /d D:\Data\Library_project
python -m pip install -r requirements.txt
docker compose up -d
docker compose ps
docker exec mysql-db mysql -uroot -padmin -e "GRANT RELOAD, FLUSH_TABLES, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'admin'@'%'; FLUSH PRIVILEGES;"
curl http://localhost:8083/connectors/mysql-source-connector/status
set MYSQL_HOST=localhost
python scripts\database\load_file.py
set MAX_ORDERS=1000
set ORDER_SLEEP_SECONDS=0
python scripts\database\generate_orders.py
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/bronze_layer.py
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/silver_layer.py
docker exec spark-master /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --master spark://spark-master:7077 --packages org.apache.hadoop:hadoop-aws:3.3.4,mysql:mysql-connector-java:8.0.33 /opt/scripts/batch/gold_layer.py
```

Realtime consumers phai chay o terminal rieng, khong nam trong checklist 1 lan duy nhat.

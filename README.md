# Real-time Smart Parking Analytics

Flow: CSV -> producer.py -> Kafka [parking-raw] -> NiFi (cleaning) -> Kafka [parking-clean] -> Spark Streaming -> Oracle -> Dashboard

## Requirements
- Docker Desktop with at least 8 GB RAM given to Docker (with less, Spark/NiFi get killed with exit code 137).
- Python 3 on the host (only for producer.py).
- Run all commands in PowerShell from the project folder.

## 1. Start the containers (first time downloads several GB, can take 15-30 min)
    docker compose up -d
    docker compose ps oracle
Wait until oracle shows (healthy). First start takes a few minutes.

## 2. Check the Oracle user
    "select 'OK' from dual;" | docker exec -i oracle-parking sqlplus -s parking/Parking_Pass_123@//localhost:1521/FREEPDB1
It must print OK. If you get ORA-01017, create the user by hand:
    "ALTER SESSION SET CONTAINER = FREEPDB1;`nCREATE USER parking IDENTIFIED BY ""Parking_Pass_123"" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;`nGRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE, CREATE PROCEDURE TO parking;`nEXIT;" | docker exec -i oracle-parking sqlplus -s sys/Oracle_Pass_123@//localhost:1521/FREEPDB1 as sysdba

## 3. Create tables and views
    Get-Content oracle\create_tables.sql | docker exec -i oracle-parking sqlplus -s parking/Parking_Pass_123@//localhost:1521/FREEPDB1
    Get-Content oracle\views.sql | docker exec -i oracle-parking sqlplus -s parking/Parking_Pass_123@//localhost:1521/FREEPDB1
Expect "Table created" twice and "View created" six times.

## 4. Create the Kafka topics
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic parking-raw --partitions 3 --replication-factor 1
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic parking-clean --partitions 3 --replication-factor 1

## 5. Start the Spark streaming job (first run downloads packages, about 1-2 min)
    docker exec -d spark-master sh -c "/opt/spark/bin/spark-submit --master local[2] --driver-memory 2g --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,com.oracle.database.jdbc:ojdbc11:23.5.0.24.07 /opt/spark-jobs/streaming_oracle.py > /tmp/stream.log 2>&1"
Check after 1-2 minutes (it only prints batches when data arrives):
    docker exec spark-master tail -3 /tmp/stream.log

## 6. NiFi (one time)
1. Open https://localhost:8443/nifi (accept the browser warning). Login: admin / adminadmin1234
2. Drag a Process Group onto the canvas, choose Upload, select nifi-flow\NiFi_Flow.json, Add. Import it ONCE only.
3. Open the group. If the controller services are disabled, right-click the group > Enable all controller services.
4. Click an empty spot on the canvas, then Start. All 6 processors must show Running.

## 7. Send data with the producer
    python -m venv .venv
    .\.venv\Scripts\pip install kafka-python
    .\.venv\Scripts\python.exe producer.py --speed 600
--speed 600 = 10 minutes of data per second (a full day takes about 2.5 min). Default is 60 (about 24 min). Stop with Ctrl+C.
The CSV must exist at data\melbourne_parking_2018-04-18.csv.

## 8. See the results
Dashboard: http://localhost:5000 (refreshes every 10 s)
Quick check:
    "select sum(entries), sum(exits) from STREET_HOURLY;" | docker exec -i oracle-parking sqlplus -s parking/Parking_Pass_123@//localhost:1521/FREEPDB1

## Stop / restart
    docker compose stop
    docker compose start
NEVER run "docker compose down -v" or "--force-recreate kafka": it deletes the Kafka and Oracle data.
If you re-run from scratch, truncate STREET_HOURLY and STREET_CAPACITY (one command per table) and delete the checkpoint first:
    docker exec spark-master rm -rf /tmp/ckpt-parking-oracle

## Known limitations
- Occupancy (v_occupancy) is an estimate: capacity = number of distinct bays seen in each street, and the old test data had a spike of entries in hour 00.
- The streaming job uses a 7-day watermark, suitable for one day of data.
- spark_jobs\parking_job.py is the batch version of the same analysis (reads parking-clean once, writes to Oracle).

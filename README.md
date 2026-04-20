# Lab 6 – Kafka + MinIO Object Store Pipeline

Extends the Lab 3 Kafka producer/consumer pipeline with **MinIO object storage**.  
Consumers accumulate Kafka messages into monthly CSV files and automatically upload each completed file to MinIO, then delete it locally.

---

## Project Structure

```
Lab6/
├── docker-compose.yml          # Full stack: Kafka, ZooKeeper, MinIO, producer, 2 consumers
├── Divvy_Trips_2019_Q4.csv     # Source dataset (Chicago bike-share Q4 2019)
├── minio_data/                 # MinIO persistent storage (bind-mounted)
├── consumer1_data/             # Staging directory for consumer1 (Topic1)
├── consumer2_data/             # Staging directory for consumer2 (Topic2)
├── producer/
│   ├── producer.py             # Reads CSV, sorts by date ASC, publishes to Kafka
│   ├── requirements.txt
│   └── Dockerfile
└── consumer/
    ├── consumer.py             # Accumulates messages by month, uploads to MinIO
    ├── requirements.txt        # kafka-python + minio
    └── Dockerfile
```

---

## Architecture

```
+-----------------------------------------------------------------------+
|                         Docker network: kafka-net                     |
|                                                                       |
|  +-----------+   +----------+   +----------+                         |
|  | ZooKeeper |<--| broker1  |   | broker2  |                         |
|  |  :2181    |<--|  :29092  |   |  :29093  |                         |
|  +-----------+   +-----+----+   +----+-----+                         |
|                        |             |                                |
|                   +----+-------------+----+                           |
|                   |   Topic1  /  Topic2   |                           |
|                   |  3 partitions, RF=2   |                           |
|                   +----------+-----------+                            |
|                              |                                        |
|  +----------------+   +------+--------+   +-----------+              |
|  | kafka-producer |   |  consumer1    |   | consumer2 |              |
|  | (sorted CSV)   |   |  (Topic1)     |   | (Topic2)  |              |
|  +----------------+   +------+--------+   +-----+-----+              |
|                               |                 |                     |
|                        +------+-----------------+------+              |
|                        |        MinIO  :9000 / :9001   |              |
|                        |   bucket: default             |              |
|                        +-------------------------------+              |
+-----------------------------------------------------------------------+
```

---

## Services

| Service | Image | Port | Description |
|---|---|---|---|
| `zookeeper` | confluentinc/cp-zookeeper:7.5.0 | 2181 | Kafka cluster coordinator |
| `broker1` | confluentinc/cp-kafka:7.5.0 | 9092 | Kafka broker 1 |
| `broker2` | confluentinc/cp-kafka:7.5.0 | 9093 | Kafka broker 2 |
| `kafka-ui` | provectuslabs/kafka-ui | 8080 | Web UI for Kafka topics |
| `kafka-init` | confluentinc/cp-kafka:7.5.0 | — | Creates Topic1 & Topic2 |
| `producer` | (local build) | — | Publishes sorted CSV rows to both topics |
| `minio` | bitnami/minio:latest | 9000 / 9001 | S3-compatible object store |
| `consumer1` | (local build) | — | Consumes Topic1, writes monthly CSVs → MinIO |
| `consumer2` | (local build) | — | Consumes Topic2, writes monthly CSVs → MinIO |

---

## How It Works

### Producer
- Reads the entire `Divvy_Trips_2019_Q4.csv` into memory.
- **Sorts all rows by `start_time` in ascending order** before publishing.
- Publishes every trip as a JSON message to both `Topic1` and `Topic2`.

### Consumers
Each consumer independently processes its assigned topic:

1. Reads messages one by one, extracting the `start_time` field.
2. Accumulates rows into a CSV file named `month_year.csv`  
   (e.g. `october_2019.csv`, `november_2019.csv`, `december_2019.csv`).
3. **When the month changes** (e.g. first message of November arrives):
   - Closes the current file (`october_2019.csv`).
   - Uploads it to MinIO bucket `default`.
   - Deletes the local copy.
   - Opens the next month's file.
4. After the producer finishes (30 s inactivity), uploads the last open file (December) and exits.

### MinIO
- Accessible via S3-compatible API at `http://localhost:9000`.
- Web console at **http://localhost:9001** (`admin` / `adminadmin!!`).
- Uploaded files are stored in the `default` bucket.

---

## CSV Output File Naming

| Month | File name |
|---|---|
| October 2019 | `october_2019.csv` |
| November 2019 | `november_2019.csv` |
| December 2019 | `december_2019.csv` |

---

## Prerequisites

- Docker Desktop (with Compose v2)

---

## Running the Stack

```powershell
cd "C:\Users\ExPikaPaka\Desktop\UNIV\Інжиніринг даних\Lab6"

# Build images and start all services
docker compose up --build
```

To run in detached mode:

```powershell
docker compose up --build -d
docker compose logs -f consumer1 consumer2
```

---

## Useful URLs

| URL | Description |
|---|---|
| http://localhost:8080 | Kafka UI |
| http://localhost:9001 | MinIO Web Console |

### MinIO credentials

| Key | Value |
|---|---|
| User | `admin` |
| Password | `adminadmin!!` |
| Bucket | `default` |

---

## Stopping the Stack

```powershell
docker compose down
```

To also remove MinIO stored data:

```powershell
docker compose down -v
Remove-Item -Recurse -Force .\minio_data, .\consumer1_data, .\consumer2_data
```

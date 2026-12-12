# Real-Time Retail Sales Analysis — Big Data Lambda Pipeline

**Stack:** Docker · Hadoop (HDFS + YARN) · Kafka · Spark (Structured Streaming + Batch) · HBase · Python  
**Authors:** Youssef ben Haj Hassine & Slah Eddine Bellagha — *ISIMG (LSIM3 Groupe A, A.U. 2026–2027)*

An end-to-end **Lambda Architecture** mini-project simulating real-time purchases across 6 Tunisian retail branches (`Tunis`, `Sfax`, `Sousse`, `Bizerte`, `Nabeul`, `Monastir`). The pipeline ingests events via **Kafka**, processes live micro-batches and historical archives with **Spark**, stores aggregated views in **HBase**, and visualizes both layers in a zero-dependency web dashboard.

---

## Architecture

```text
 producer.py ──► Kafka ("purchases") ──► Spark Structured Streaming ──► HDFS /projet/raw (CSV archive)
  (simulated                                     ├──► Console: live revenue per store (10s batches)
   purchases)                                    └──► live_snapshot.json (live curve + alerts >= 500 DT)

 HDFS /projet/raw ──► Spark Batch (YARN) ──► HDFS /projet/stats (TSV) ──► ImportTsv ──► HBase "sales_stats"
                                                                                                  │
                                       Web Dashboard (app/dashboard.py :8500) ◄───────────────────┘
```

### Key Features
- **Speed Layer (Real-Time):** 10-second Spark micro-batches compute live store revenue, track a batch-by-batch timeline curve, and flag high-value purchases (`>= 500 DT`).
- **Batch Layer (Historical):** Spark Batch runs on **YARN** across worker nodes to calculate `nb_sales`, `revenue`, and `avg_basket` grouped by **store**, **category**, and **payment method**.
- **NoSQL Serving (HBase):** `ImportTsv` (MapReduce on YARN) loads aggregated stats into `sales_stats` using prefix RowKeys (`store:`, `category:`, `payment:`) for instant `get` and `ROWPREFIXFILTER` scans.
- **Offline-Ready Web Dashboard:** Pure Python (`http.server`) UI at `http://localhost:8500` displaying live curves, alerts, store/category/payment charts, and an interactive HBase table explorer via HBase REST (`:8070`).

---

## Project Structure

```text
├── docker-compose.yml               # 3-node cluster (liliasfaxi/hadoop-cluster: 1 master + 2 workers)
├── COMMANDS.txt                     # Quick copy-paste command cheatsheet
├── .gitignore                       # Ignores runtime snapshots and caches
├── .gitattributes                   # Enforces LF line endings on .sh and .py files
├── app/
│   ├── start-services.sh            # Starts HDFS, YARN, HBase (+ REST :8070), ZooKeeper, Kafka
│   ├── producer.py                  # Simulated JSON purchase generator (--rate, --count)
│   ├── streaming_job.py             # Spark Structured Streaming: Kafka -> HDFS + console + JSON snapshot
│   ├── batch_job.py                 # Spark Batch on YARN: HDFS -> store/category/payment TSV
│   ├── load_hbase.sh                # Loads /projet/stats into HBase table sales_stats via ImportTsv
│   └── dashboard.py                 # Lightweight web dashboard (http://localhost:8500)
└── docs/
    ├── Project_Explanation.pdf      # Architecture & design summary
    ├── Presentation_BigData_EN.pptx # English presentation deck (with speaker notes)
    └── Presentation_BigData_FR.pptx # French presentation deck (with speaker notes)
```

> `app/` is bind-mounted into `mp-hadoop-master` at `/root/projet`.

---

## Quick Start

### 1. Start the Docker cluster & Big Data services
Make sure Docker Desktop is running, then from the repository root:
```bash
docker compose up -d
docker exec -it mp-hadoop-master bash /root/projet/start-services.sh
```
Verify `jps` shows `NameNode`, `SecondaryNameNode`, `ResourceManager`, `HQuorumPeer`, `HMaster`, `HRegionServer`, `RESTServer`, and `Kafka`.

### 2. Terminal 1 — Start Spark Structured Streaming
```bash
docker exec -it mp-hadoop-master bash
spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /root/projet/streaming_job.py
```
*(The first run downloads the Spark–Kafka connector from Maven Central; subsequent runs use the local `/root/.ivy2` cache.)*

### 3. Terminal 2 — Stream simulated purchases into Kafka
```bash
docker exec -it mp-hadoop-master bash
cd /root/projet
python3 producer.py --rate 5 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic purchases
```
Let it run for ~30–60 seconds, then stop both terminals with `Ctrl+C` (or keep them running while viewing the dashboard).

### 4. Run the Spark Batch job on YARN & load HBase
```bash
docker exec -it mp-hadoop-master bash
spark-submit --master yarn /root/projet/batch_job.py
bash /root/projet/load_hbase.sh
```

Query HBase from the shell if desired:
```bash
hbase shell
  scan 'sales_stats'
  get 'sales_stats', 'store:Tunis'
  scan 'sales_stats', {ROWPREFIXFILTER => 'category:'}
  scan 'sales_stats', {ROWPREFIXFILTER => 'payment:'}
```

### 5. Launch the visual web dashboard (host machine)
```bash
python app/dashboard.py
```
Opens **http://localhost:8500** automatically.

### Stop / Resume (preserves cached jars)
```bash
docker compose stop    # pause containers without deleting /root/.ivy2 cache
docker compose start   # resume later, then re-run start-services.sh
```
*(Use `docker compose down` only for a full teardown.)*

---

## Web UIs

| Service | URL | Purpose |
|---------|-----|---------|
| **Project Dashboard** | http://localhost:8500 | Live stream curve, alerts, HBase charts & prefix explorer |
| **HDFS NameNode** | http://localhost:9870 | Browse `/projet/raw` and `/projet/stats` |
| **YARN ResourceManager** | http://localhost:8088 | Inspect Spark Batch & `ImportTsv` MapReduce jobs |
| **HBase Master** | http://localhost:16010 | Inspect table `sales_stats` |
| **Spark UI** | http://localhost:4040 | Monitor streaming micro-batches while running |

---

## HBase Data Model

Table `sales_stats` (column family `stats`):

| RowKey | `stats:nb_sales` | `stats:revenue` | `stats:avg_basket` |
|--------|-----------------|-----------------|--------------------|
| `store:Tunis` | 22 | 3316.81 | 150.76 |
| `category:Electronics` | 23 | 9477.50 | 412.07 |
| `payment:Visa` | 16 | 4402.13 | 275.13 |

Prefixing keys (`store:`, `category:`, `payment:`) lets a single HBase table serve all three analytical dimensions via instant point lookups or `ROWPREFIXFILTER` scans.

---

## Credits
Built on top of the course Hadoop cluster Docker image (`liliasfaxi/hadoop-cluster:latest`) for the ISIMG FISE3 / LSIM3 Big Data curriculum.

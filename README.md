# Channel Watch

Live ship traffic, sea state and weather warnings for the English Channel. Every AIS position is joined with the
nearest weather station and active warnings and rated by risk. Lambda architecture: Kafka, HDFS, Spark (batch and
streaming), HBase, Hive, Streamlit, all in Docker Compose.

![Replay view](docs/images/dashboard-replay.jpg)

## Architecture

```mermaid
flowchart LR
    subgraph src [Sources]
        AIS[AISStream<br/>WebSocket]
        OM[Open-Meteo<br/>Marine API]
        MA[Meteoalarm<br/>warnings]
    end
    subgraph ing [Ingestion]
        NIFI[Apache NiFi<br/>4 flows]
        KAFKA[(Kafka<br/>4 topics)]
    end
    subgraph batch [Batch layer]
        RAW[(HDFS raw)]
        CUR[(HDFS curated)]
        ENR[(HDFS enriched)]
    end
    subgraph speed [Speed layer]
        STR[streaming_pipeline.py]
    end
    subgraph serving [Serving layer]
        HIVE[Hive tables and<br/>batch views<br/>Spark Thrift Server]
        HBASE[(HBase)]
    end
    subgraph ml [Machine learning]
        FEAT[(HDFS features)]
        TRAIN[train_experiments.py<br/>LR · RF · GBT]
        MODEL[(HDFS models)]
    end
    DASH[Streamlit dashboard<br/>Live · Replay · History]

    AIS --> NIFI
    OM --> NIFI
    MA --> NIFI
    NIFI --> KAFKA
    KAFKA -- raw_ingest.py --> RAW
    RAW -- curate.py --> CUR
    CUR -- enrich.py --> ENR
    ENR --> HIVE
    KAFKA --> STR
    STR --> HBASE
    HBASE -- Live --> DASH
    ENR -- Replay --> DASH
    HIVE -- History --> DASH
    ENR -- features.py --> FEAT
    FEAT --> TRAIN
    TRAIN -- finalize_model.py --> MODEL
```

- **Batch layer:** `raw_ingest.py` copies Kafka to HDFS, `curate.py` cleans it, `enrich.py` adds weather, warnings
  and risk.
- **Speed layer:** `streaming_pipeline.py` does the same enrichment on the live stream and writes to HBase.
- **Serving layer:** HBase for the live map, Hive tables and batch views for History.
- **ML:** predicts whether a vessel will manoeuvre (speed ±2 kn or course ±20°) in the next 15 minutes.

## Quick start

Requirements: Docker Desktop with at least 12 GB of memory (on Apple Silicon, enable Rosetta emulation) and an
[AISStream](https://aisstream.io) API key.

```bash
git clone https://github.com/kateqwerty001/maritime-traffic-bigdata.git
cd maritime-traffic-bigdata
cp .env.example .env              # set NIFI_USER and NIFI_PASSWORD (12+ characters)
./scripts/pipeline.sh up          # containers, Spark jobs, batch scheduler
```

Then start NiFi by hand at <https://localhost:8443/nifi>:

1. First time only: import the four flows from `nifi/` (drag a Process Group onto the canvas, upload the JSON)
   and set `AISSTREAM_API_KEY` in the `Maritime-Secrets` parameter context.
2. Right-click the canvas → **Enable all controller services**, then **Start**.

Dashboard: <http://localhost:8501>. Live fills within minutes. Once `./scripts/pipeline.sh status` shows curated
data, run `./scripts/pipeline.sh batch --all` once to build Replay and History.

## Pipeline commands

| Command | |
|---|---|
| `up` / `down` | start / stop everything (data is kept) |
| `status` | running jobs, newest data per layer, memory |
| `start` / `stop [job]` | streaming jobs: `raw_ingest`, `curate`, `streaming_pipeline` |
| `batch [--all]` | `enrich.py` for the last 2 days (or everything), then the Hive scripts |
| `schedule [stop]` | run `batch` every 6 hours in the background |
| `logs job` | follow a job's log |

`raw_ingest` runs every 30 min, `curate` every 5 min, `streaming_pipeline` continuously. Memory and frequency can
be changed with `RAW_MEM`, `CURATE_MEM`, `STREAM_MEM`, `ENRICH_MEM`, `BATCH_EVERY_H`, `BATCH_DAYS`.

## Dashboard

**Live:** vessels from HBase, refreshed every 10 s. Click a vessel to see its last 6 hours in yellow.

![Live view](docs/images/dashboard-live.jpg)

![Live view with a vessel track](docs/images/dashboard-live-track.jpg)

**Replay:** the same map for any moment of the archive (top of this page).

**History:** charts from the Hive batch views, per month or for the whole archive.

![Vessels by risk status and traffic by hour](docs/images/history-risk-traffic.jpg)

![Behaviour by vessel type in and outside hazards, traffic density](docs/images/history-behaviour.jpg)

![Wave height at weather stations](docs/images/history-station-weather.jpg)

## Rule-based hazard assessment

Risk level 0–3 is the worst of ([`risk.py`](spark/jobs/common/risk.py)):

| | 1 | 2 | 3 |
|---|---|---|---|
| Wave height | ≥ 2.5 m | ≥ 4 m | ≥ 6 m |
| Current | ≥ 3.5 km/h | ≥ 5.5 km/h | |
| Meteoalarm warning within 20 km | moderate | severe | extreme |

Status compares now with the projected position 30 and 60 min ahead: *in_hazard* (≥ 2 now, not easing), *approaching_hazard* (≥ 2 ahead), *leaving_hazard* (≥ 2 now and easing below current level), *watch* (≥ 1 now or ahead), *clear*, *no_data* (no wave data / no station within 20 km).

## Data

| Where | What |
|---|---|
| HDFS `/datalake/raw`, `curated`, `enriched` | Parquet, partitioned by date `dt` |
| HBase `vessels_latest` | latest report per vessel |
| HBase `ais_positions` | all live reports, key `MMSI#reversed_time` |
| Hive `maritime.*` | external tables over HDFS ([`external_tables.sql`](hive/external_tables.sql)) and batch views ([`batch_views.sql`](hive/batch_views.sql)) |

Query Hive:

```bash
docker exec -it spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000
```
```sql
SELECT * FROM maritime.behaviour_by_type WHERE month = 'all' AND vessel_category = 'cargo';
```

## Machine learning

```bash
docker exec -w /opt/spark-jobs/jobs spark /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 6g features.py
docker exec -w /opt/spark-jobs/jobs spark /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 6g train_experiments.py --allow-retrospective
```

Compares logistic regression, random forest and GBT. `finalize_model.py` packages the run set in its `RUN_ID`.
Analysis in [`notebooks/`](notebooks).

## Web interfaces

| | |
|---|---|
| Dashboard | <http://localhost:8501> |
| NiFi | <https://localhost:8443/nifi> |
| HDFS | <http://localhost:9870> |
| HBase | <http://localhost:16010> |
| Spark jobs | <http://localhost:4040> |
| Hive (JDBC) | `localhost:10000` |

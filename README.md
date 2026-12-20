# Channel Watch

Live ship traffic, sea state and weather warnings for the English Channel. Every AIS position is joined with the
nearest weather station and active warnings and rated by risk. Lambda architecture: Kafka, HDFS, Spark (batch and
streaming), HBase, Hive, Streamlit, all in Docker Compose.

## Architecture

![Lambda architecture for maritime risk monitoring](docs/images/architecture.png)

## How to run

Docker Desktop with at least 14 GB of memory and an [AISStream](https://aisstream.io) API key.

```bash
cp .env.example .env
./scripts/pipeline.sh setup
```

1. NiFi at <https://localhost:8443/nifi> (login from `.env`): first time, import the four flows from `nifi/` and set
   `AISSTREAM_API_KEY` in the `Maritime-Secrets` parameter context; then **Enable all controller services** and
   **Start**.
2. Live layer (stream, risk, model, HBase), once `docker exec namenode hdfs dfsadmin -safemode get` says OFF:
   ```bash
   docker exec -d spark sh -c 'cd /opt/spark-jobs/jobs && python3 run_maritime.py --run-id main --allow-retrospective --adopt-existing-archive --with-hbase >> /tmp/run_maritime.log 2>&1'
   ```
3. Batch layer (enrich + Hive), first the whole archive, then every 6 hours:
   ```bash
   ./scripts/pipeline.sh batch --all
   ./scripts/pipeline.sh schedule
   ```
4. Dashboard: <http://localhost:8501>.

## Dashboard

Live: vessels from HBase, alerts and latest messages.

![Live](docs/images/live.jpg)

Live, selected vessel: risk now and ahead, manoeuvre prediction, last 6 hours of its track.

![Live, selected vessel](docs/images/live-vessel.jpg)

Live, filtered by vessel type.

![Live, vessel type filter](docs/images/live-filter.jpg)

Replay: any moment of the archive, from Hive.

![Replay](docs/images/replay.jpg)

History: batch views in Hive.

![History](docs/images/history.jpg)

History: weather at every station, any hour.

![Station weather](docs/images/history-weather.jpg)

## Rule-based hazard assessment

Risk level 0–3 is the worst of ([`risk.py`](spark/jobs/common/risk.py)):

| | 1 | 2 | 3 |
|---|---|---|---|
| Wave height | ≥ 2.5 m | ≥ 4 m | ≥ 6 m |
| Current | ≥ 3.5 km/h | ≥ 5.5 km/h | |
| Meteoalarm warning within 20 km | moderate | severe | extreme |

Status compares now with the projected position 30 and 60 min ahead: *in_hazard* (≥ 2 now, not easing), *approaching_hazard* (≥ 2 ahead), *leaving_hazard* (≥ 2 now and easing below current level), *watch* (≥ 1 now or ahead), *clear*, *no_data* (no wave data / no station within 20 km).


## Machine learning model

Predicts whether a moving vessel will manoeuvre (change speed by ≥ 2 kn or course by ≥ 20°) in the next 15 minutes.
A gradient-boosted tree classifier (Spark MLlib) uses the vessel's last 15 minutes of movement, its type and size,
the sea state, nearby warnings and the rule-based risk. The streaming job scores every moving vessel every 5 minutes
and writes the probability to HBase (`vessels_latest`, family `p`), shown in the vessel card on the Live page.

#!/bin/bash
# script to run our pipeline (see README)
set -e

cd "$(dirname "$0")/.."
SCRIPT="$PWD/scripts/pipeline.sh"
mkdir -p logs

BATCH_EVERY_H=${BATCH_EVERY_H:-6}
BATCH_DAYS=${BATCH_DAYS:-2}
RAW_MEM=${RAW_MEM:-1g}
CURATE_MEM=${CURATE_MEM:-2g}
STREAM_MEM=${STREAM_MEM:-3g}
ENRICH_MEM=${ENRICH_MEM:-4g}

KAFKA=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
JOBS="raw_ingest curate streaming_pipeline"
# JVM crash reports (hs_err_pid*.log) go to /tmp in the container, not into spark/jobs (mounted from the repo)
JVM_OPTS="--driver-java-options -XX:ErrorFile=/tmp/hs_err_pid%p.log"
HIVE_WAIT_S=${HIVE_WAIT_S:-300}

usage() {
    echo "usage: ./scripts/pipeline.sh COMMAND"
    echo
    echo "  up                 start everything (containers, spark jobs, scheduler)"
    echo "  down               stop everything"
    echo "  status             show what is running"
    echo "  setup              only start containers and install python packages"
    echo "  start [job...]     start streaming jobs: $JOBS"
    echo "  stop [job...]      stop streaming jobs"
    echo "  batch [--all]      run enrich.py + hive scripts once (--all = whole archive)"
    echo "  schedule [stop]    run batch every $BATCH_EVERY_H hours in background"
    echo "  logs JOB           show log of a job or of batch"
}

spark_args() {
    case $1 in
        raw_ingest) echo "--master 'local[2]' --driver-memory $RAW_MEM $JVM_OPTS --conf spark.jars.ivy=/tmp/.ivy2 --packages $KAFKA raw_ingest.py" ;;
        curate) echo "--master 'local[2]' --driver-memory $CURATE_MEM $JVM_OPTS curate.py" ;;
        streaming_pipeline) echo "--master 'local[2]' --driver-memory $STREAM_MEM $JVM_OPTS --conf spark.jars.ivy=/tmp/.ivy2 --packages $KAFKA streaming_pipeline.py" ;;
    esac
}

# spark_args runs inside $( ), where `exit` only leaves the subshell: check job names before using them
check_jobs() {
    for job in "$@"; do
        case " $JOBS " in
            *" $job "*) ;;
            *) echo "unknown job: $job (jobs: $JOBS)"; exit 1 ;;
        esac
    done
}

is_running() {
    docker exec spark sh -c "ps -eo args | grep -v grep | grep -q ' $1.py'"
}

hdfs_ok() {
    docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)"
}

hive_ok() {
    docker exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -e "SELECT 1;" >/dev/null 2>&1
}

wait_hive() {
    waited=0
    until hive_ok; do
        if [ $waited -ge $HIVE_WAIT_S ]; then
            echo "hive (spark-thrift) not answering after ${HIVE_WAIT_S}s, see: docker logs spark-thrift"
            exit 1
        fi
        sleep 5; waited=$((waited + 5))
    done
}

run_sql() {
    echo "running $1"
    docker cp "$1" spark-thrift:/tmp/run.sql >/dev/null
    # `|| rc=$?`: with set -e a failing beeline inside $( ) would end the script before the error is printed
    rc=0
    out=$(docker exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 --silent=true \
          -f /tmp/run.sql 2>&1) || rc=$?
    if [ $rc -ne 0 ] || echo "$out" | grep -q "^Error"; then
        echo "$out" | grep -A3 "^Error"
        echo "ERROR in $1"
        exit 1
    fi
}

setup() {
    if [ ! -f .env ]; then
        echo "no .env file, copy .env.example to .env first"
        exit 1
    fi
    docker compose up -d --build

    echo "waiting for hdfs..."
    until hdfs_ok; do sleep 5; done

    if ! docker exec spark python3 -c "import geopandas, fiona, happybase, pyarrow" 2>/dev/null; then
        echo "installing python packages in spark (takes a few minutes)"
        docker exec spark bash -c "grep -vE '^(jupyter|ipykernel|pyspark)' /opt/spark-jobs/requirements.txt > /tmp/req.txt && pip install -q -r /tmp/req.txt"
    fi

    echo "waiting for hive..."
    wait_hive

    echo
    echo "now start nifi by hand: https://localhost:8443/nifi"
    echo "right click -> Enable all controller services, right click -> Start (see README)"
}

start_jobs() {
    check_jobs ${@:-$JOBS}
    for job in ${@:-$JOBS}; do
        if is_running $job; then
            echo "$job already running"
            continue
        fi
        # loop so the job starts again if it crashes
        docker exec -d -w /opt/spark-jobs/jobs spark sh -c \
            "while true; do /opt/spark/bin/spark-submit $(spark_args $job); sleep 30; done >> /tmp/$job.log 2>&1"
        echo "$job started"
    done
}

stop_jobs() {
    check_jobs ${@:-$JOBS}
    for job in ${@:-$JOBS}; do
        docker exec spark sh -c "ps -eo pid,args | grep -v grep | grep 'while true.* $job.py' | awk '{print \$1}' | xargs -r kill" || true
        docker exec spark sh -c "ps -eo pid,args | grep -v grep | grep 'SparkSubmit.* $job.py' | awk '{print \$1}' | xargs -r kill" || true
        echo "$job stopped"
    done
}

batch() {
    if [ "$1" = "--all" ]; then
        dates=""
    else
        dates="--from-date $(docker exec spark date -u -d "$((BATCH_DAYS - 1)) days ago" +%F) --to-date $(docker exec spark date -u +%F)"
    fi
    echo "$(date -u) batch started: enrich.py $dates"
    docker exec -w /opt/spark-jobs/jobs spark /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory $ENRICH_MEM \
        $JVM_OPTS enrich.py $dates
    wait_hive
    run_sql hive/external_tables.sql
    run_sql hive/batch_views.sql
    echo "$(date -u) batch done"
}

schedule() {
    if [ "$1" = "stop" ]; then
        if [ -f logs/scheduler.pid ]; then
            pid=$(cat logs/scheduler.pid)
            pkill -P $pid sleep 2>/dev/null || true
            kill $pid 2>/dev/null || true
            rm logs/scheduler.pid
        fi
        echo "scheduler stopped"
        return
    fi
    if [ -f logs/scheduler.pid ] && kill -0 $(cat logs/scheduler.pid) 2>/dev/null; then
        echo "scheduler already running"
        return
    fi
    nohup "$SCRIPT" loop >> logs/batch.log 2>&1 &
    echo $! > logs/scheduler.pid
    echo "scheduler started, batch every $BATCH_EVERY_H h (log: logs/batch.log)"
}

loop() {
    while true; do
        "$SCRIPT" batch || echo "$(date -u) batch failed"
        sleep $((BATCH_EVERY_H * 3600))
    done
}

status() {
    docker compose ps --format "table {{.Name}}\t{{.Status}}"
    echo
    for job in $JOBS; do
        if is_running $job; then echo "$job: running"; else echo "$job: stopped"; fi
    done
    if [ -f logs/scheduler.pid ] && kill -0 $(cat logs/scheduler.pid) 2>/dev/null; then
        echo "scheduler: running"
    else
        echo "scheduler: stopped"
    fi
    echo
    if hdfs_ok; then
        echo "newest data:"
        for p in raw/ais_vessel_positions curated/positions enriched/ais_positions enriched/ais_positions_stream; do
            echo "  $p  $(docker exec namenode hdfs dfs -ls /datalake/$p 2>/dev/null | grep -o 'dt=[0-9-]*' | sort | tail -1)"
        done
    else
        echo "hdfs datanode is down, try: docker restart datanode"
    fi
    echo
    docker stats --no-stream --format "{{.Name}}: {{.MemUsage}}"
}

logs() {
    if [ "$1" = "batch" ]; then
        tail -f logs/batch.log
    else
        docker exec spark tail -f /tmp/$1.log
    fi
}

case $1 in
    up) setup; start_jobs; schedule; echo "dashboard: http://localhost:8501" ;;
    down) schedule stop; stop_jobs; docker compose stop ;;
    setup) setup ;;
    start) shift; start_jobs "$@" ;;
    stop) shift; stop_jobs "$@" ;;
    batch) batch "$2" ;;
    schedule) schedule "$2" ;;
    loop) loop ;;
    status) status ;;
    logs) logs "$2" ;;
    *) usage ;;
esac

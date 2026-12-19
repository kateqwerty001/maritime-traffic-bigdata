"""Single-machine supervisor: archive -> live stream -> archive/labels/refit.

Run inside the existing spark Docker container. Sequential Spark JVMs fit a
small Docker Desktop memory budget. A persistent streaming checkpoint and
archive offsets are reused. Never run two supervisors/legacy writers together.
"""
import argparse
import fcntl
import os
from pathlib import Path
import re
import signal
import subprocess
import time
from uuid import uuid4

HERE = Path(__file__).resolve().parent
SUBMIT = "/opt/spark/bin/spark-submit"
PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
STOP = False
CHILD = None


def log(*args):
    print(time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), "[supervisor]", *args, flush=True)


def stop_request(signum, frame):
    global STOP
    STOP = True


def launch(name, memory, job_args, kafka=False):
    global CHILD
    cmd = [SUBMIT, "--master", "local[2]", "--driver-memory", memory]
    if kafka:
        cmd += ["--conf", "spark.jars.ivy=/tmp/.ivy2", "--packages", PACKAGES]
    cmd += ["--conf", "spark.hadoop.dfs.replication=1", str(HERE / name)] + list(job_args)
    log("start", name, " ".join(job_args))
    CHILD = subprocess.Popen(cmd, start_new_session=True)
    return CHILD


def terminate(proc):
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=45)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait()


def finite(name, memory, args, kafka=False):
    proc = launch(name, memory, args, kafka)
    while proc.poll() is None:
        if STOP:
            terminate(proc)
            return False
        time.sleep(2)
    if proc.returncode:
        raise RuntimeError(f"{name} exited with code {proc.returncode}; see log above. "
                           "Correct the problem and restart with the SAME run-id/checkpoints.")
    log("finished", name)
    return not STOP


def live(a):
    marker = Path("/tmp/maritime_stop_" + uuid4().hex)
    args = ["--production", "--ml-run-id", a.run_id, "--ml-model-version", "latest",
            "--ml-allow-retrospective", "--stop-file", str(marker)]
    if not a.with_hbase:
        args.append("--skip-hbase")
    proc = launch("streaming_pipeline.py", a.stream_memory, args, kafka=True)
    deadline = time.monotonic() + a.cycle_minutes*60
    try:
        while not STOP and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(2)
        if proc.poll() is not None:
            raise RuntimeError(f"Streaming exited early ({proc.returncode}); see log above")
        log("request stream stop for", "shutdown" if STOP else "scheduled maintenance")
        marker.touch()
        try:
            rc = proc.wait(timeout=180)
        except subprocess.TimeoutExpired:
            log("stream stop exceeded 180s; terminate, durable batches will resume")
            terminate(proc)
            rc = proc.returncode
        if rc and not STOP:
            log("stream stopped with code", rc, "; continue with committed batch prefix")
    finally:
        if proc.poll() is None:
            terminate(proc)
        if marker.exists():
            marker.unlink()
    return not STOP


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="main")
    p.add_argument("--cycle-minutes", type=int, default=60)
    p.add_argument("--stream-memory", default="2g")
    p.add_argument("--batch-memory", default="3g")
    p.add_argument("--archive-memory", default="2g")
    p.add_argument("--allow-retrospective", action="store_true")
    p.add_argument("--adopt-existing-archive", action="store_true")
    p.add_argument("--with-hbase", action="store_true", help="Preserve team's existing HBase publishing, not new ML family integration")
    p.add_argument("--maintenance-only", action="store_true")
    a = p.parse_args()
    if not a.allow_retrospective:
        p.error("Course-project models are not certified; use --allow-retrospective")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", a.run_id) or a.cycle_minutes < 10:
        p.error("Invalid run ID or cycle (minimum 10 minutes)")
    for m in (a.stream_memory, a.batch_memory, a.archive_memory):
        if not re.fullmatch(r"[1-9][0-9]*[gGmM]", m):
            p.error("Memory must be a value such as 2g or 1536m")
    signal.signal(signal.SIGINT, stop_request)
    signal.signal(signal.SIGTERM, stop_request)
    # One writer inside the spark container; also stop earlier manually launched jobs.
    lock = open("/tmp/maritime_final_supervisor.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit("Another maritime supervisor is running")
    try:
        archive_args = ["--adopt-existing-archive"] if a.adopt_existing_archive else []
        # At startup capture/archive new Kafka records then process any already
        # completed production stream data left over from an earlier session.
        while not STOP:
            if not finite("archive_to_hdfs.py", a.archive_memory, archive_args, kafka=True):
                break
            archive_args = []  # metadata adoption is a one-time migration, not routine
            if not finite("automatic_retraining.py", a.batch_memory, ["--run-id", a.run_id]):
                break
            if a.maintenance_only:
                break
            if not live(a):
                break
    finally:
        if CHILD is not None:
            terminate(CHILD)
        lock.close()
        log("stopped; HDFS checkpoints preserved")


if __name__ == "__main__":
    main()

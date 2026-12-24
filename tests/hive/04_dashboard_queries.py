"""TC-HIVE-04: speed of the dashboard queries and partition pruning.
Run inside the dashboard container:  docker exec -i dashboard python - < tests/hive/04_dashboard_queries.py"""
import re
import time

from pyhive import hive

cur = hive.connect(host="spark-thrift", port=10000, username="dashboard", database="maritime").cursor()
DAY = "CAST('2026-12-07' AS DATE)"
SNAP = ("SELECT * FROM (SELECT MMSI, time_utc, ROW_NUMBER() OVER (PARTITION BY MMSI ORDER BY time_utc DESC) rn "
        "FROM enriched_positions WHERE {dt}is_vessel AND has_position "
        "AND time_utc > CAST('2026-12-07 12:00:00' AS TIMESTAMP) AND time_utc <= CAST('2026-12-07 12:30:00' AS TIMESTAMP)) t WHERE rn = 1")


def run(label, sql):
    t = time.time()
    cur.execute(sql)
    n = len(cur.fetchall())
    print(f"{label:<44}{n:>7} rows {time.time() - t:6.2f} s")


def pruning(sql):
    cur.execute("EXPLAIN FORMATTED " + sql)
    plan = "\n".join(r[0] for r in cur.fetchall())
    f = re.findall(r"PartitionFilters: \[[^\]]*\]", plan)
    return re.sub(r"#\d+", "", f[0]).replace("isnotnull(dt), ", "") if f else "no partition filter"


print("-- Replay snapshot (30 min window, 07 Dec 12:00)")
run("with dt filter (partition pruning)", SNAP.format(dt=f"dt BETWEEN {DAY} AND {DAY} AND "))
run("without dt filter (all partitions)", SNAP.format(dt=""))
print("   plan with dt filter   :", pruning(SNAP.format(dt=f"dt BETWEEN {DAY} AND {DAY} AND ")))
print("   plan without dt filter:", pruning(SNAP.format(dt="")))
print("-- History queries")
run("daily_risk_status (pre-computed)", "SELECT day, risk_status, vessels FROM daily_risk_status")
run("same aggregate from positions_clean", "SELECT to_date(time_utc), risk_status, COUNT(DISTINCT MMSI) FROM positions_clean GROUP BY 1, 2")
run("hourly_traffic", "SELECT hour_of_day, AVG(vessels) FROM hourly_traffic GROUP BY hour_of_day")
run("behaviour_by_type", "SELECT * FROM behaviour_by_type WHERE month = 'all'")
run("traffic_density", "SELECT lat, lon, SUM(reports) FROM traffic_density GROUP BY lat, lon")
run("station_weather_hourly (one hour)", "SELECT * FROM station_weather_hourly WHERE hour = CAST('2026-12-07 12:00:00' AS TIMESTAMP)")

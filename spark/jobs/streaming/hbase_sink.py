import logging
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.hbase_schema import (
    FAMILIES, HBASE_HOST, HBASE_THRIFT_PORT, ROWKEY_MAX_US, ROWKEY_SEP, ROWKEY_TS_DIGITS, TABLE,
    column_family_map,
)

logger = logging.getLogger("hbase_sink")


def _connect(host, port, timeout_ms=60_000):
    import happybase
    return happybase.Connection(host, port=port, timeout=timeout_ms)


def ensure_table(host=HBASE_HOST, port=HBASE_THRIFT_PORT, retries=30, wait_s=10):
    """Creates the table if missing. Retries while HBase is still starting (driver, at job start)."""
    for attempt in range(1, retries + 1):
        try:
            conn = _connect(host, port)
            try:
                if TABLE.encode() not in conn.tables():
                    conn.create_table(TABLE, FAMILIES)
                    logger.warning("[hbase] created table %s with families %s", TABLE, list(FAMILIES))
                return
            finally:
                conn.close()
        except Exception as e:
            logger.warning("[hbase] %s:%s not ready (%s/%s): %s", host, port, attempt, retries, e)
            time.sleep(wait_s)
    raise RuntimeError(f"HBase Thrift {host}:{port} not reachable")


def row_key_col(mmsi="MMSI", time_utc="time_utc"):
    """<MMSI>#<reversed epoch micros, zero-padded> as a Spark column (see hbase_schema)."""
    rev = (F.lit(ROWKEY_MAX_US) - F.expr(f"unix_micros({time_utc})")).cast("string")
    return F.concat(F.col(mmsi), F.lit(ROWKEY_SEP), F.lpad(rev, ROWKEY_TS_DIGITS, "0"))


def write_to_hbase(df: DataFrame, host=HBASE_HOST, port=HBASE_THRIFT_PORT, batch_size=1000):
    """One Put per row; columns mapped to families by hbase_schema, NULLs skipped.
    Columns not declared in hbase_schema are not written (logged), so the schema stays explicit."""
    cf_map = column_family_map()
    known = [c for c in df.columns if c in cf_map]
    unknown = [c for c in df.columns if c not in cf_map]
    if unknown:
        logger.warning("[hbase] columns not in hbase_schema, not written: %s", unknown)

    out = (df.filter(F.col("MMSI").isNotNull() & F.col("time_utc").isNotNull())
             .select(row_key_col().alias("_rowkey"),
                     *[F.col(c).cast("string").alias(c) for c in known]))
    qualifiers = {c: f"{cf_map[c]}:{c}".encode() for c in known}

    def _write_partition(rows):
        conn = _connect(host, port)
        try:
            with conn.table(TABLE).batch(batch_size=batch_size) as b:
                for r in rows:
                    d = r.asDict()
                    key = d.pop("_rowkey")
                    data = {qualifiers[c]: v.encode("utf-8") for c, v in d.items() if v is not None}
                    if data:
                        b.put(key.encode("utf-8"), data)
        finally:
            conn.close()

    out.foreachPartition(_write_partition)

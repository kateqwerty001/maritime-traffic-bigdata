"""Publish deterministic Parquet files into ordinary partitioned HDFS tables.

Source is an already committed, immutable tree. Hidden temp files are excluded
from table reads. Each copy is renamed atomically, and retries never append a
second copy. Single writer per table; completed batch metadata remains separate.
"""
from uuid import uuid4
from streaming.ml_io import filesystem


def register_table(spark, table, adopt=False):
    P, fs = filesystem(spark, table)
    fs.mkdirs(P(table))
    meta = table + "/_spark_metadata"
    if fs.exists(P(meta)):
        if not adopt:
            raise RuntimeError(f"{meta} exists; stop legacy writers and use --adopt-existing-archive "
                               "once to preserve the metadata under a hidden backup name")
        backup = table + "/_legacy_spark_metadata_" + uuid4().hex
        if not fs.rename(P(meta), P(backup)):
            raise RuntimeError("Could not preserve legacy streaming metadata")
        print(f"[archive] retained former file-sink metadata: {backup}", flush=True)


def publish_table(spark, source, table, prefix):
    """Retain the source; copy each committed partition file once."""
    P, fs = filesystem(spark, source)
    source_path = P(source).toUri().getPath().rstrip("/") + "/"
    conf = spark._jsc.hadoopConfiguration()
    files = fs.listFiles(P(source), True)
    n = 0
    while files.hasNext():
        status = files.next()
        file = status.getPath()
        if not file.getName().endswith(".parquet"):
            continue
        rel = file.toUri().getPath()[len(source_path):]
        if "/" in rel:
            partition, name = rel.rsplit("/", 1)
            dest_dir = table + "/" + partition
        else:
            name, dest_dir = rel, table
        dest = P(dest_dir + "/" + prefix + "-" + name)
        fs.mkdirs(P(dest_dir))
        if fs.exists(dest):
            if fs.getFileStatus(dest).getLen() != status.getLen():
                raise RuntimeError(f"Existing output file differs: {dest}")
            n += 1
            continue
        tmp = P(dest_dir + "/_copy_" + uuid4().hex)
        try:
            ok = spark._jvm.org.apache.hadoop.fs.FileUtil.copy(
                fs, file, fs, tmp, False, False, conf)
            if not ok or fs.getFileStatus(tmp).getLen() != status.getLen():
                raise RuntimeError(f"Copy failed: {file}")
            if not fs.rename(tmp, dest):
                raise RuntimeError(f"Could not publish {dest}")
        finally:
            if fs.exists(tmp):
                fs.delete(tmp, False)
        n += 1
    return n

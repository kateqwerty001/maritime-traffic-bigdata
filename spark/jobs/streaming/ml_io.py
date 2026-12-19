"""Small driver-side Hadoop filesystem operations for the ML batch commits."""
import json


def filesystem(spark, path):
    P = spark._jvm.org.apache.hadoop.fs.Path
    return P, P(path).getFileSystem(spark._jsc.hadoopConfiguration())


def read_json(spark, path):
    """Read metadata directly from HDFS, without submitting a Spark job."""
    P, fs = filesystem(spark, path)
    stream = fs.open(P(path))
    try:
        reader = spark._jvm.java.io.BufferedReader(
            spark._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        try:
            lines = []
            while True:
                line = reader.readLine()
                if line is None:
                    break
                lines.append(line)
            return json.loads("\n".join(lines))
        finally:
            reader.close()
    finally:
        stream.close()


def write_json(fs, P, path, value):
    out = fs.create(P(path), False)
    try:
        out.writeBytes(json.dumps(value, ensure_ascii=True, allow_nan=False) + "\n")
    finally:
        out.close()


def numeric_dirs(fs, P, root):
    if not fs.exists(P(root)):
        return []
    return sorted(int(x.getPath().getName()) for x in fs.listStatus(P(root))
                  if x.isDirectory() and x.getPath().getName().isdigit())


def publish(fs, P, staging, destination):
    """Single writer; do not overwrite existing commits."""
    if fs.exists(P(destination)) or not fs.rename(P(staging), P(destination)):
        raise RuntimeError(f"Could not publish {destination}")

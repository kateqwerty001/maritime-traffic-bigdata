import re

from pyspark.sql import functions as F

from common.config import CELL, METRIC_CRS, NUTS_LEGACY_MAP


# ---------------------------------------------------------------- geo
def hav_km(lat1, lon1, lat2, lon2):
    a = (F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2)
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2))
         * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2))
    return 2 * 6371.0088 * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def attach_nearest_station(pos, stations, max_km, lat="Latitude", lon="Longitude", prefix="", valid=None):
    k_lat, k_lon, sid = f"{prefix}c_lat", f"{prefix}c_lon", f"{prefix}station_id"
    valid = F.col("has_position") if valid is None else valid
    p = (pos.withColumn(k_lat, F.round(F.col(lat) * CELL).cast("int"))
            .withColumn(k_lon, F.round(F.col(lon) * CELL).cast("int")))
    cells = (p.filter(valid).select(k_lat, k_lon).distinct()
             .withColumn("lat", F.col(k_lat) / CELL)
             .withColumn("lon", F.col(k_lon) / CELL))
    nearest = (cells.crossJoin(F.broadcast(stations))
               .withColumn("d", hav_km(F.col("lat"), F.col("lon"), F.col("s_lat"), F.col("s_lon")))
               .groupBy(k_lat, k_lon).agg(F.min(F.struct("d", "station_id")).alias("n"))
               .select(k_lat, k_lon, F.col("n.station_id").alias(sid)))
    out = (p.join(F.broadcast(nearest), [k_lat, k_lon], "left")
            .join(F.broadcast(stations.withColumnRenamed("station_id", sid)), sid, "left")
            .withColumn(f"{prefix}dist_to_station_km",
                        F.round(hav_km(F.col(lat), F.col(lon), F.col("s_lat"), F.col("s_lon")), 3))
            .withColumn(f"{prefix}st_ok",
                        F.when(F.col(f"{prefix}dist_to_station_km") <= max_km, F.col(sid)))
            .drop(k_lat, k_lon, "s_lat", "s_lon"))
    return out if prefix else out.withColumn("minute", F.date_trunc("minute", "time_utc"))


def station_alert_distances(spark, av, stations, nuts_path):
    import geopandas as gpd
    import pandas as pd
    from shapely.geometry import Polygon
    from shapely.ops import unary_union

    st = stations.toPandas()
    pts = gpd.GeoSeries(gpd.points_from_xy(st["s_lon"], st["s_lat"]),
                        crs="EPSG:4326").to_crs(METRIC_CRS)

    nuts = gpd.read_file(nuts_path)
    if nuts.crs is None:
        nuts = nuts.set_crs("EPSG:3035")
    nuts = nuts[nuts["NUTS_ID"].str.len() == 5].to_crs(METRIC_CRS)
    nuts_geom = dict(zip(nuts["NUTS_ID"], nuts.geometry))

    def parse_polygon(s):                       # "lat,lon lat,lon ..." (UK)
        try:
            ring = []
            for p in (s or "").split():
                lat, lon = map(float, p.split(","))
                ring.append((lon, lat))
            if len(ring) < 3:
                return None
            return gpd.GeoSeries([Polygon(ring).buffer(0)], crs="EPSG:4326") \
                      .to_crs(METRIC_CRS).iloc[0]
        except ValueError:
            return None

    def parse_geocode(s):
        codes = {NUTS_LEGACY_MAP.get(c, c)
                for c in re.findall(r"[A-Z]{2}[A-Z0-9]{3}", s or "")}
        geoms = [nuts_geom[c] for c in codes if c in nuts_geom]
        return unary_union(geoms) if geoms else None

    rows, unresolved = [], set()
    for r in av.select("alert_key", "cap_polygon", "cap_geocode", "cap_area_desc") \
               .toPandas().itertuples():
        g = parse_polygon(r.cap_polygon)
        if g is None:
            g = parse_geocode(r.cap_geocode)
        if g is None:
            unresolved.add(f"{r.cap_area_desc} | {r.cap_geocode}")
            continue
        rows.append(pd.DataFrame({"alert_key": r.alert_key,
                                  "station_id": st["station_id"],
                                  "dist_km": pts.distance(g).to_numpy() / 1000.0}))

    print(f"[alerts] versions with geometry: {len(rows)}, without geometry: "
        f"{len({*unresolved})} unique descriptions")
    for u in sorted(unresolved)[:10]:
        print("   without geometry:", u)
    if not rows:
        return None
    return spark.createDataFrame(pd.concat(rows, ignore_index=True))
"""
Generate a physically square (equal km x km) water-only spatial grid over
La Manche (English Channel) and export to NiFi JSON and GeoJSON formats.

Dependencies:
    pip install numpy global-land-mask
"""

from dataclasses import dataclass
import json
import math
from pathlib import Path
from typing import List, Tuple
import numpy as np
from global_land_mask import globe


@dataclass(frozen=True)
class BoundingBox:
    """Geographic bounding box in decimal degrees (WGS84)."""
    lat_min: float
    lat_max: float
    lon_min: float
    lon_max: float

    @property
    def mid_lat(self) -> float:
        return (self.lat_min + self.lat_max) / 2.0


def sample_square_water_grid(
    bbox: BoundingBox, d_lat: float
) -> Tuple[float, List[Tuple[float, float]]]:
    """
    Generate a mesh with equal physical North-South and East-West spacing
    by scaling d_lon by 1 / cos(mid_lat), keeping only water coordinates.
    """
    cos_lat = math.cos(math.radians(bbox.mid_lat))
    d_lon = d_lat / cos_lat

    latitudes = np.arange(bbox.lat_min, bbox.lat_max + d_lat / 2.0, d_lat)
    longitudes = np.arange(bbox.lon_min, bbox.lon_max + d_lon / 2.0, d_lon)

    water_points: List[Tuple[float, float]] = []
    for lat in latitudes:
        for lon in longitudes:
            if globe.is_ocean(float(lat), float(lon)):
                water_points.append((round(float(lat), 6), round(float(lon), 6)))

    return d_lon, water_points


def find_optimal_square_grid(
    bbox: BoundingBox,
    target_count: int = 1000,
    max_iterations: int = 40,
) -> Tuple[float, float, List[Tuple[float, float]]]:
    """
    Binary search for the d_lat (and scaled d_lon) that produces
    `target_count` water-only points.
    """
    low_d_lat, high_d_lat = 0.005, 0.500
    best_d_lat = high_d_lat
    best_d_lon = high_d_lat
    best_points: List[Tuple[float, float]] = []

    for _ in range(max_iterations):
        mid_d_lat = (low_d_lat + high_d_lat) / 2.0
        d_lon, points = sample_square_water_grid(bbox, mid_d_lat)

        if len(points) >= target_count:
            best_d_lat = mid_d_lat
            best_d_lon = d_lon
            best_points = points
            low_d_lat = mid_d_lat
        else:
            high_d_lat = mid_d_lat

    if len(best_points) > target_count:
        indices = np.linspace(0, len(best_points) - 1, target_count, dtype=int)
        best_points = [best_points[i] for i in indices]

    return best_d_lat, best_d_lon, best_points


def build_nifi_payload(coords: List[Tuple[float, float]]) -> dict:
    return {
        "stations": [
            {
                "id": f"marine_{idx:04d}",
                "latitude": lat,
                "longitude": lon,
            }
            for idx, (lat, lon) in enumerate(coords, start=1)
        ]
    }


def build_geojson_payload(coords: List[Tuple[float, float]]) -> dict:
    return {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "id": f"marine_{idx:04d}",
                    "latitude": lat,
                    "longitude": lon,
                    "marker-color": "#0077be",
                    "marker-size": "small",
                },
                "geometry": {
                    "type": "Point",
                    "coordinates": [lon, lat],
                },
            }
            for idx, (lat, lon) in enumerate(coords, start=1)
        ],
    }


def main() -> None:
    la_manche_bbox = BoundingBox(
        lat_min=48.5,
        lat_max=50.8,
        lon_min=-5.0,
        lon_max=1.0,
    )

    target_count = 1000

    d_lat, d_lon, water_coords = find_optimal_square_grid(
        bbox=la_manche_bbox,
        target_count=target_count,
    )

    ns_km = d_lat * 111.32
    ew_km = d_lon * 111.32 * math.cos(math.radians(la_manche_bbox.mid_lat))

    Path(f"la_manche_stations_{target_count}.json").write_text(
        json.dumps(build_nifi_payload(water_coords), indent=2), encoding="utf-8"
    )
    Path(f"la_manche_stations_{target_count}.geojson").write_text(
        json.dumps(build_geojson_payload(water_coords), indent=2), encoding="utf-8"
    )

    print(f"d_lat : {d_lat:.6f} deg (~{ns_km:.2f} km)")
    print(f"d_lon : {d_lon:.6f} deg (~{ew_km:.2f} km)")
    print(f"Count : {len(water_coords)} stations")


if __name__ == "__main__":
    main()
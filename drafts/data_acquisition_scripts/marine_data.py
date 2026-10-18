import json
import pandas as pd
import requests
import time
import os
from datetime import datetime

AIS_FILE = "ais_data_stream_australia.jsonl"
OUTPUT_WEATHER_FILE = "smart_marine_weather.csv"
URL = "https://marine-api.open-meteo.com/v1/marine"

# Full list of all available marine metrics from Open-Meteo
ALL_MARINE_METRICS = (
    "wave_height,wave_direction,wave_period,"
    "wind_wave_height,wind_wave_direction,wind_wave_period,"
    "swell_wave_height,swell_wave_direction,swell_wave_period,"
    "ocean_current_velocity,ocean_current_direction"
)

def get_active_marine_grid():
    """Reads AIS data and collects only the grid squares where ships are actually present."""
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Analyzing AIS traffic to build the grid...")
    active_grid_nodes = set()
    
    with open(AIS_FILE, "r", encoding="utf-8") as file:
        for line in file:
            try:
                data = json.loads(line)
                msg_type = data.get("MessageType")
                
                # Extract coordinates only from dynamic position reports
                if msg_type in ["PositionReport", "StandardClassBPositionReport"]:
                    # Safely handle the nested JSON structure differences between Class A and B
                    if msg_type == "PositionReport":
                        pos = data.get("Message", {}).get("PositionReport", {})
                    else:
                        pos = data.get("Message", {}).get("StandardClassBPositionReport", {})
                        
                    lat = pos.get("Latitude")
                    lon = pos.get("Longitude")
                    
                    if lat is not None and lon is not None:
                        # Round to 1 degree to create a uniform ~111x111 km grid square
                        grid_lat = round(lat)
                        grid_lon = round(lon)
                        
                        active_grid_nodes.add((grid_lat, grid_lon))
            except json.JSONDecodeError:
                continue

    print(f"✅ Found active marine grid squares: {len(active_grid_nodes)}")
    return list(active_grid_nodes)

def fetch_weather_for_active_grid(grid):
    """Fetches comprehensive weather data EXCLUSIVELY for the active marine squares."""
    total_points = len(grid)
    print(f"Expected API limit usage: {total_points} out of 10,000 requests.\n")
    
    # Flag to write headers only on the first save operation
    write_header = not os.path.exists(OUTPUT_WEATHER_FILE)

    for i, (lat, lon) in enumerate(grid, 1):
        params = {
            "latitude": lat,
            "longitude": lon,
            "hourly": ALL_MARINE_METRICS,
            "forecast_days": 7
        }
        
        try:
            # Record the exact timestamp when the API request was made
            request_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            
            response = requests.get(URL, params=params)
            if response.status_code == 200:
                hourly = response.json().get("hourly", {})
                
                # Ensure the grid point is actually in the ocean (not inland Australia)
                if "time" in hourly:
                    # Pandas automatically expands the dictionary of lists into a DataFrame
                    df_point = pd.DataFrame(hourly)
                    
                    # Add custom metadata columns
                    df_point["latitude"] = lat
                    df_point["longitude"] = lon
                    df_point["requested_at"] = request_timestamp
                    
                    # Reorder columns to put metadata first for better readability
                    cols = ["requested_at", "latitude", "longitude", "time"]
                    other_cols = [c for c in df_point.columns if c not in cols]
                    df_point = df_point[cols + other_cols]
                    
                    # Drop rows where wave_height is missing (landmass filtering)
                    df_point.dropna(subset=["wave_height"], inplace=True)
                    
                    # Append the cleaned chunk to the CSV file
                    if not df_point.empty:
                        df_point.to_csv(OUTPUT_WEATHER_FILE, mode='a', header=write_header, index=False)
                        write_header = False # Headers are written, skip for subsequent iterations
                        
        except Exception as e:
            print(f"Network error for [{lat}, {lon}]: {e}")
            
        # Progress tracker
        if i % 20 == 0:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Downloaded {i}/{total_points} squares...")
            
        # Throttling to prevent API rate limiting (HTTP 429)
        time.sleep(0.3) 

if __name__ == "__main__":
    # 1. Discover where the ships actually navigated
    smart_grid = get_active_marine_grid()
    
    # 2. Download weather data only for those specific locations
    if smart_grid:
        fetch_weather_for_active_grid(smart_grid)
        print(f"\n🚀 Done! Weather dataset saved as {OUTPUT_WEATHER_FILE}")
    else:
        print("No dynamic coordinates found in the provided AIS file.")
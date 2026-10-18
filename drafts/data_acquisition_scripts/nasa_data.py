import requests
import pandas as pd
from datetime import datetime

NASA_EONET_URL = "https://eonet.gsfc.nasa.gov/api/v3/events"
OUTPUT_FILE = "nasa_active_events.csv"

def fetch_comprehensive_active_events():
    """Fetches all currently active natural events from NASA EONET with MAXIMAL data extraction."""
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Connecting to NASA API to fetch comprehensive active events...")
    
    params = {"status": "open"}
    
    try:
        response = requests.get(NASA_EONET_URL, params=params)
        
        if response.status_code == 200:
            events_data = response.json().get("events", [])
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Received {len(events_data)} active events. Extracting all available fields...")
            
            records = []
            
            for event in events_data:
                # 1. Event-level metadata
                event_id = event.get("id")
                title = event.get("title")
                description = event.get("description", "")
                event_link = event.get("link", "")
                status = "closed" if event.get("closed") else "open"
                
                # 2. Categories (flattened into comma-separated strings)
                categories = event.get("categories", [])
                category_ids = ",".join([cat.get("id", "") for cat in categories])
                category_titles = ",".join([cat.get("title", "") for cat in categories])
                
                # 3. Sources (flattened into comma-separated strings)
                sources = event.get("sources", [])
                source_ids = ",".join([src.get("id", "") for src in sources])
                source_urls = ",".join([src.get("url", "") for src in sources])
                
                # 4. Geometries (Trajectory points, polygons, and magnitude)
                geometries = event.get("geometry", [])
                for geo in geometries:
                    date_recorded = geo.get("date")
                    coordinates = geo.get("coordinates")
                    geo_type = geo.get("type")
                    magnitude_value = geo.get("magnitudeValue")
                    magnitude_unit = geo.get("magnitudeUnit")
                    
                    # Safely extract latitude and longitude if the geometry is a single Point
                    lat, lon = None, None
                    if geo_type == "Point" and isinstance(coordinates, list) and len(coordinates) == 2:
                        lon, lat = coordinates
                        
                    records.append({
                        "event_id": event_id,
                        "title": title,
                        "description": description,
                        "category_ids": category_ids,
                        "category_titles": category_titles,
                        "source_ids": source_ids,
                        "source_urls": source_urls,
                        "event_link": event_link,
                        "status": status,
                        "recorded_at": date_recorded,
                        "geometry_type": geo_type,
                        "latitude": lat,
                        "longitude": lon,
                        "raw_coordinates": str(coordinates), # Preserves Polygon data for advanced GIS mapping
                        "magnitude_value": magnitude_value,
                        "magnitude_unit": magnitude_unit
                    })
            
            # Save to CSV using Pandas
            if records:
                df = pd.DataFrame(records)
                # Sort chronologically by event and time
                df.sort_values(by=["event_id", "recorded_at"], inplace=True)
                df.to_csv(OUTPUT_FILE, index=False)
                
                print(f"✅ Successfully downloaded and saved {len(df)} detailed records.")
                print(f"🚀 Comprehensive dataset saved to {OUTPUT_FILE}")
            else:
                print("No active events found.")
                
        else:
            print(f"API Error: HTTP {response.status_code}")
            
    except Exception as e:
        print(f"Network error: {e}")

if __name__ == "__main__":
    fetch_comprehensive_active_events()
import asyncio
import websockets
import json
import aiofiles
import time
from datetime import datetime

# Connection settings
API_KEY = "API_KEY" 
ENDPOINT = "wss://stream.aisstream.io/v0/stream"
OUTPUT_FILE = "ais_data_stream_australia.jsonl"

# Runtime settings
RUNTIME_MINUTES = 20
RUNTIME_SECONDS = RUNTIME_MINUTES * 60

subscription_message = {
    "APIKey": API_KEY,
    "BoundingBoxes": [[[-10.0, 110.0], [-45.0, 155.0]]]
}

async def collect_ais_data():
    start_time = time.time()
    total_messages = 0
    
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Starting data collection for exactly {RUNTIME_MINUTES} minutes...")
    
    # The while loop ensures we reconnect if dropped, but only if time is still remaining
    while time.time() - start_time < RUNTIME_SECONDS:
        try:
            async with websockets.connect(ENDPOINT) as websocket:
                await websocket.send(json.dumps(subscription_message))
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Connection established. Collecting ALL data...\n")
                
                async with aiofiles.open(OUTPUT_FILE, mode="a", encoding="utf-8") as file:
                    
                    async for message in websocket:
                        # 1. Check if 20 minutes have passed
                        if time.time() - start_time >= RUNTIME_SECONDS:
                            print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Time limit reached. Closing connection...")
                            return total_messages # Exit the function and return the final count
                            
                        raw_message = message.decode('utf-8') if isinstance(message, bytes) else message
                        
                        # 2. Asynchronously save EVERYTHING to the file
                        await file.write(raw_message + "\n")
                        await file.flush() 
                        
                        # 3. Increment the counter
                        total_messages += 1
                        
                        # 4. Parse JSON for the terminal
                        msg_data = json.loads(raw_message)
                        msg_type = msg_data.get("MessageType")
                        meta = msg_data.get("MetaData", {})
                        mmsi = meta.get("MMSI", "Unknown")
                        ship_name = meta.get("ShipName", "Unknown").strip()
                        
                        # --- LARGE SHIPS (Class A) ---
                        if msg_type == "PositionReport":
                            pos = msg_data.get("Message", {}).get("PositionReport", {})
                            lat, lon, speed = pos.get("Latitude"), pos.get("Longitude"), pos.get("Sog")
                            print(f"📍 CLASS A  | MMSI: {mmsi} | Ship: {ship_name} | Coord: [{lat}, {lon}] | Spd: {speed}")
                            
                        elif msg_type == "ShipStaticData":
                            stat = msg_data.get("Message", {}).get("ShipStaticData", {})
                            imo, ship_type = stat.get("ImoNumber"), stat.get("Type")
                            print(f"🚢 STATIC   | MMSI: {mmsi} | Ship: {ship_name} | IMO: {imo} | Type: {ship_type}")
                        
                        # --- SMALL SHIPS (Class B: Yachts, Fishing boats) ---
                        elif msg_type in ["StandardClassBPositionReport", "ExtendedClassBPositionReport"]:
                            pos = msg_data.get("Message", {}).get(msg_type, {})
                            lat, lon, speed = pos.get("Latitude"), pos.get("Longitude"), pos.get("Sog")
                            print(f"⛵ CLASS B  | MMSI: {mmsi} | Ship: {ship_name} | Coord: [{lat}, {lon}] | Spd: {speed}")
                        
                        # --- NAVIGATION AIDS (Buoys, Lighthouses, Platforms) ---
                        elif msg_type == "AtonReport":
                            aton = msg_data.get("Message", {}).get("AtonReport", {})
                            name = aton.get("Name", "Unknown").strip()
                            lat, lon = aton.get("Latitude"), aton.get("Longitude")
                            print(f"🗼 ATON     | MMSI: {mmsi} | Name: {name} | Coord: [{lat}, {lon}]")
                        
                        # --- SHORE TOWERS (Base Stations) ---
                        elif msg_type == "BaseStationReport":
                            base = msg_data.get("Message", {}).get("BaseStationReport", {})
                            lat, lon = base.get("Latitude"), base.get("Longitude")
                            print(f"🏢 BASE STN | MMSI: {mmsi} | Coord: [{lat}, {lon}]")
                        
                        # --- EVERYTHING ELSE ---
                        else:
                            print(f"📡 OTHER    | Type: {msg_type:<28} | MMSI: {mmsi} | Name: {ship_name}")

        except websockets.exceptions.ConnectionClosed as e:
            if time.time() - start_time >= RUNTIME_SECONDS:
                break
            print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Connection closed by server: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)
        except Exception as e:
            if time.time() - start_time >= RUNTIME_SECONDS:
                break
            print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Network error: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)
            
    return total_messages

if __name__ == "__main__":
    try:
        # Capture the returned message count
        final_count = asyncio.run(collect_ais_data())
        print(f"\n✅ Collection complete! Successfully saved {final_count} messages in {RUNTIME_MINUTES} minutes.")
    except KeyboardInterrupt:
        print(f"\n⏹️ Data collection stopped manually by the user. Data saved to {OUTPUT_FILE}")
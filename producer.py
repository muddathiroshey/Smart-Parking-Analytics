"""
Smart Parking data source (REAL data).

Polls the City of Melbourne in-ground parking bay sensors, compares each
poll with the previous one, and sends an event to the Kafka topic
"parking-raw" every time a bay changes:

    Unoccupied -> Present   =>  "entry"
    Present    -> Unoccupied =>  "exit"

Data: https://data.melbourne.vic.gov.au/explore/dataset/on-street-parking-bay-sensors/
Fields we use: kerbsideid, zone_number, status_description,
               status_timestamp, lastupdated, location

Run:
    python parking_live_source.py                  # poll live + send to Kafka
    python parking_live_source.py --dry-run        # poll live, just print events
    python parking_live_source.py --file sample.json --dry-run --max-polls 1
"""

import argparse
import json
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

URL = ("https://data.melbourne.vic.gov.au/api/v2/catalog/datasets/"
       "on-street-parking-bay-sensors/exports/json")


def fetch(url, path):
    """Return the list of bay records, from a local file or from the API."""
    if path:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    else:
        req = urllib.request.Request(url, headers={"User-Agent": "parking-project/1.0"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.load(resp)
    # the export is a plain list, but the records API wraps it in {"results": [...]}
    if isinstance(data, dict):
        data = data.get("results") or data.get("records") or []
    return data


def get_lat_lon(location):
    """location can be a dict, a list, or a text like '-37.81, 144.96'."""
    try:
        if isinstance(location, dict):
            return float(location["lat"]), float(location["lon"])
        if isinstance(location, (list, tuple)):
            return float(location[0]), float(location[1])
        if isinstance(location, str) and "," in location:
            lat, lon = location.split(",")[:2]
            return float(lat), float(lon)
    except (KeyError, ValueError, TypeError, IndexError):
        pass
    return None, None


def parse_bay(rec):
    """Pull out only what we need from one raw record."""
    bay_id = rec.get("kerbsideid")
    if bay_id in (None, ""):
        return None
    lat, lon = get_lat_lon(rec.get("location"))
    return {
        "bay_id": str(bay_id),
        "zone_number": rec.get("zone_number"),
        "present": str(rec.get("status_description", "")).strip().lower() == "present",
        "status_timestamp": rec.get("status_timestamp"),
        "lat": lat,
        "lon": lon,
    }


def find_changes(state, bays):
    """Compare this poll with the last one. Returns (events, new_state)."""
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    events, new_state = [], {}
    for bay in bays:
        new_state[bay["bay_id"]] = bay["present"]
        old = state.get(bay["bay_id"])
        if old is None or old == bay["present"]:
            continue    # first time we see this bay, or nothing changed
        events.append({
            "event_id": str(uuid.uuid4()),
            "zone_number": bay["zone_number"],
            "bay_id": bay["bay_id"],
            "event_type": "entry" if bay["present"] else "exit",
            "event_time": bay["status_timestamp"],   # when the sensor changed (UTC)
            "ingest_time": now,                      # when we noticed it (UTC)
            "lat": bay["lat"],
            "lon": bay["lon"],
        })
    return events, new_state


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="parking-raw")
    p.add_argument("--interval", type=int, default=60, help="seconds between polls")
    p.add_argument("--url", default=URL)
    p.add_argument("--file", help="read a local JSON file instead of calling the API")
    p.add_argument("--send-initial", action="store_true",
                   help="on the first poll, also send every occupied bay as an 'entry'")
    p.add_argument("--max-polls", type=int, default=0, help="0 = run forever")
    p.add_argument("--dry-run", action="store_true", help="print events, don't use Kafka")
    args = p.parse_args()

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    state, polls, last_newest, same_count = {}, 0, None, 0
    try:
        while args.max_polls == 0 or polls < args.max_polls:
            try:
                raw = fetch(args.url, args.file)
            except Exception as e:           # network problems shouldn't kill the script
                print(f"poll failed: {e}")
                time.sleep(args.interval)
                continue

            bays = [b for b in (parse_bay(r) for r in raw) if b]

            # warn if the sensor feed stops updating (the dataset notes say outages happen)
            newest = max((b["status_timestamp"] or "" for b in bays), default="")
            same_count = same_count + 1 if newest == last_newest else 0
            last_newest = newest

            if same_count >= 5 and bays:
                melb_hour = datetime.now(ZoneInfo("Australia/Melbourne")).hour
                if 7 <= melb_hour <= 22:
                    print(f"warning: feed unchanged for {same_count} polls during active hours, possible outage")
            events, state_before = find_changes(state, bays)
            if polls == 0 and args.send_initial:
                for b in bays:
                    if b["present"]:
                        events.append({
                            "event_id": str(uuid.uuid4()), "zone_number": b["zone_number"],
                            "bay_id": b["bay_id"], "event_type": "entry",
                            "event_time": b["status_timestamp"],
                            "ingest_time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                            "lat": b["lat"], "lon": b["lon"],
                        })
            state = state_before

            for e in events:
                if args.dry_run:
                    print(json.dumps(e))
                else:
                    producer.send(args.topic, key=e["zone_number"], value=e)

            occupied = sum(state.values())
            print(f"poll {polls + 1}: {len(bays)} bays, {occupied} occupied, {len(events)} changes sent")
            polls += 1
            if args.max_polls == 0 or polls < args.max_polls:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        if producer:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    main()
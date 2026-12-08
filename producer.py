import argparse
import csv
import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

MELBOURNE = ZoneInfo("Australia/Melbourne")


def to_utc(text):
    """'04/18/2018 03:06:10 PM' (Melbourne time) -> UTC datetime, or None if bad."""
    try:
        t = datetime.strptime(text.strip(), "%m/%d/%Y %I:%M:%S %p")
    except (ValueError, AttributeError):
        return None
    return t.replace(tzinfo=MELBOURNE).astimezone(timezone.utc)

def load_events(path):
    """Turn every CSV row into an entry and an exit event, sorted by time."""
    events = []
    with open(path, encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            arrive, leave = to_utc(row["ArrivalTime"]), to_utc(row["DepartureTime"])
            if not arrive or not leave:
                continue    # can't place the event in time, skip the row
            for kind, when in (("entry", arrive), ("exit", leave)):
                events.append((when, kind == "exit", {   # entries sort before exits at the same second
                    "event_id": hashlib.sha1("|".join([row["StreetId"], row["BayId"], kind, when.isoformat(timespec="seconds"), row["StreetName"], row["Sign"], row["DurationMinutes"]]).encode("utf-8")).hexdigest(),
                    "zone_number": row["StreetId"],
                    "bay_id": row["BayId"],
                    "event_type": kind,
                    "event_time": when.isoformat(timespec="seconds"),
                    "street_name": row["StreetName"],
                    "sign": row["Sign"],                    # may be empty, left for NiFi to clean
                    "duration_minutes": row["DurationMinutes"],  # may be 0 or bad, same
                }))
    events.sort(key=lambda e: e[:2])
    return [e[2] for e in events]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="parking-raw")
    p.add_argument("--file", default="data/melbourne_parking_2018-04-18.csv")
    p.add_argument("--speed", type=float, default=60, help="60 = one minute of data per second")
    p.add_argument("--dry-run", action="store_true", help="print events, don't use Kafka")
    args = p.parse_args()

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            key_serializer=lambda k: str(k).encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    events = load_events(args.file)
    print(f"loaded {len(events)} events from {args.file}")
    try:
        prev = datetime.fromisoformat(events[0]["event_time"])
        for i, e in enumerate(events, 1):
            now = datetime.fromisoformat(e["event_time"])
            time.sleep((now - prev).total_seconds() / args.speed)   # wait the (sped-up) gap
            prev = now
            
            e["ingest_time"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            if args.dry_run:
                print(json.dumps(e))
            else:
                producer.send(args.topic, key=e["zone_number"], value=e)
            if i % 1000 == 0:
                print(f"sent {i}/{len(events)}, data time {e['event_time']}")
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        if producer:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    main()

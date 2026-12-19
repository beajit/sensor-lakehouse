"""Simulated fleet of geo-tagged survey vehicles streaming telemetry into Kafka.

Each vehicle random-walks inside an operating area around Bremen and emits IMU,
environment and battery readings. To exercise the pipeline's data-quality layer the
simulator deliberately injects faults: invalid coordinates, missing timestamps,
out-of-geofence positions, malformed JSON, far-too-late and future events, plus
producer-side duplicates (same event_id re-sent).

Optionally, every N-th reading also uploads a small synthetic camera frame (PNG)
to object storage and references it via `frame_uri` - the usual pattern for
image/video data: binaries in object storage, metadata in the table format.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import signal
import struct
import time
import uuid
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

# Vehicles move inside this box (lat_min, lat_max, lon_min, lon_max) - inside the pipeline geofence.
OPERATING_AREA = (53.03, 53.13, 8.70, 8.90)
METERS_PER_DEG_LAT = 111_320.0

FAULT_TYPES = (
    "invalid_coordinates",
    "missing_event_ts",
    "negative_battery",
    "outside_geofence",
    "future_event_ts",
    "too_late",
    "malformed_json",
    "late_but_valid",
)


@dataclass
class Vehicle:
    vehicle_id: str
    lat: float
    lon: float
    heading_deg: float
    speed_mps: float
    battery_pct: float
    temp_base_c: float

    @classmethod
    def spawn(cls, index: int, rng: random.Random) -> Vehicle:
        lat_min, lat_max, lon_min, lon_max = OPERATING_AREA
        return cls(
            vehicle_id=f"veh-{index:03d}",
            lat=rng.uniform(lat_min, lat_max),
            lon=rng.uniform(lon_min, lon_max),
            heading_deg=rng.uniform(0, 360),
            speed_mps=rng.uniform(2, 12),
            battery_pct=rng.uniform(60, 100),
            temp_base_c=rng.uniform(2, 9),
        )

    def step(self, dt_s: float, rng: random.Random) -> None:
        self.heading_deg = (self.heading_deg + rng.gauss(0, 8)) % 360
        self.speed_mps = min(max(self.speed_mps + rng.gauss(0, 0.4), 0.0), 25.0)
        dist = self.speed_mps * dt_s
        rad = math.radians(self.heading_deg)
        self.lat += dist * math.cos(rad) / METERS_PER_DEG_LAT
        self.lon += dist * math.sin(rad) / (METERS_PER_DEG_LAT * math.cos(math.radians(self.lat)))

        lat_min, lat_max, lon_min, lon_max = OPERATING_AREA
        if not lat_min <= self.lat <= lat_max:  # bounce off the boundary
            self.lat = min(max(self.lat, lat_min), lat_max)
            self.heading_deg = (180 - self.heading_deg) % 360
        if not lon_min <= self.lon <= lon_max:
            self.lon = min(max(self.lon, lon_min), lon_max)
            self.heading_deg = (360 - self.heading_deg) % 360

        self.battery_pct -= 0.002 * dt_s * (1 + self.speed_mps / 10)
        if self.battery_pct < 8:
            self.battery_pct = 100.0  # swapped battery


def make_record(v: Vehicle, now: datetime, rng: random.Random) -> dict:
    vibration = abs(rng.gauss(0.6 + v.speed_mps * 0.05, 0.25))
    if rng.random() < 0.01:  # rare mechanical anomaly -> label for the ML dataset
        vibration += rng.uniform(3.0, 6.0)
    return {
        "schema_version": 1,
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "vehicle_id": v.vehicle_id,
        "sensor_id": f"{v.vehicle_id}-imu-01",
        "event_ts": now.isoformat(timespec="milliseconds"),
        "lat": round(v.lat, 6),
        "lon": round(v.lon, 6),
        "alt_m": round(5 + rng.gauss(0, 0.8), 2),
        "speed_mps": round(v.speed_mps, 3),
        "heading_deg": round(v.heading_deg, 2),
        "temperature_c": round(v.temp_base_c + rng.gauss(0, 0.3), 2),
        "vibration_rms": round(vibration, 4),
        "battery_pct": round(v.battery_pct, 2),
        "frame_uri": None,
    }


def inject_fault(record: dict, rng: random.Random, fault_rate: float) -> tuple[bytes, str | None]:
    """Return the serialised payload and the injected fault type (or None)."""
    if rng.random() >= fault_rate:
        return json.dumps(record).encode(), None

    fault = rng.choice(FAULT_TYPES)
    rec = dict(record)
    ts = datetime.fromisoformat(rec["event_ts"])
    if fault == "invalid_coordinates":
        rec["lat"] = rng.choice([999.0, -123.4, None])
    elif fault == "missing_event_ts":
        rec["event_ts"] = None
    elif fault == "negative_battery":
        rec["battery_pct"] = -rng.uniform(1, 50)
    elif fault == "outside_geofence":
        rec["lat"], rec["lon"] = 48.137, 11.575  # Munich
    elif fault == "future_event_ts":
        rec["event_ts"] = (ts + timedelta(hours=2)).isoformat(timespec="milliseconds")
    elif fault == "too_late":
        rec["event_ts"] = (ts - timedelta(days=5)).isoformat(timespec="milliseconds")
    elif fault == "late_but_valid":
        rec["event_ts"] = (ts - timedelta(minutes=rng.randint(5, 90))).isoformat(timespec="milliseconds")
        return json.dumps(rec).encode(), fault
    elif fault == "malformed_json":
        return json.dumps(rec).encode()[:-7], fault
    return json.dumps(rec).encode(), fault


def tiny_png(width: int, height: int, rgb: tuple[int, int, int]) -> bytes:
    """Generate a small gradient PNG without third-party libraries."""

    def chunk(kind: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))

    raw = bytearray()
    for y in range(height):
        raw.append(0)  # filter type: none
        for x in range(width):
            raw += bytes(((rgb[0] + x * 3) % 256, (rgb[1] + y * 3) % 256, rgb[2]))
    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header)
            + chunk(b"IDAT", zlib.compress(bytes(raw))) + chunk(b"IEND", b""))


class FrameStore:
    """Uploads synthetic camera frames to S3-compatible object storage."""

    def __init__(self, endpoint: str, bucket: str, access_key: str, secret_key: str):
        import boto3  # optional dependency, only needed when frames are enabled

        self.bucket = bucket
        self.client = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id=access_key,
            aws_secret_access_key=secret_key, region_name="us-east-1",
        )

    def put(self, record: dict, rng: random.Random) -> str | None:
        day = record["event_ts"][:10]
        key = f"frames/{record['vehicle_id']}/{day}/{record['event_id']}.png"
        color = (rng.randrange(256), rng.randrange(256), rng.randrange(256))
        try:
            self.client.put_object(
                Bucket=self.bucket, Key=key, Body=tiny_png(64, 48, color), ContentType="image/png",
                Metadata={"vehicle_id": record["vehicle_id"], "event_id": record["event_id"]},
            )
            return f"s3://{self.bucket}/{key}"
        except Exception as exc:  # noqa: BLE001 - frames are best-effort
            print(f"[simulator] frame upload failed: {exc}", flush=True)
            return None


def parse_args() -> argparse.Namespace:
    env = os.getenv
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=env("KAFKA_TOPIC", "sensor.telemetry"))
    p.add_argument("--vehicles", type=int, default=int(env("VEHICLES", "25")))
    p.add_argument("--rate-hz", type=float, default=float(env("RATE_HZ", "2")), help="readings/s per vehicle")
    p.add_argument("--fault-rate", type=float, default=float(env("FAULT_RATE", "0.03")))
    p.add_argument("--duplicate-rate", type=float, default=float(env("DUPLICATE_RATE", "0.01")))
    p.add_argument("--duration-s", type=float, default=float(env("DURATION_S", "0")), help="0 = forever")
    p.add_argument("--seed", type=int, default=int(env("SEED", "42")))
    p.add_argument("--frame-every", type=int, default=int(env("FRAME_EVERY_N", "0")), help="0 = off")
    p.add_argument("--s3-endpoint", default=env("S3_ENDPOINT", "http://minio:9000"))
    p.add_argument("--frame-bucket", default=env("FRAME_BUCKET", "raw-media"))
    return p.parse_args()


def main() -> None:
    args = parse_args()
    from confluent_kafka import Producer  # imported lazily so unit tests need no Kafka client

    rng = random.Random(args.seed)
    fleet = [Vehicle.spawn(i, rng) for i in range(args.vehicles)]
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 50,
    })
    frames = None
    if args.frame_every > 0:
        frames = FrameStore(args.s3_endpoint, args.frame_bucket,
                            os.getenv("AWS_ACCESS_KEY_ID", ""), os.getenv("AWS_SECRET_ACCESS_KEY", ""))

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    interval = 1.0 / args.rate_hz
    started = last_report = time.monotonic()
    sent = faults = dups = counter = 0

    print(f"[simulator] {args.vehicles} vehicles @ {args.rate_hz} Hz -> {args.bootstrap}/{args.topic}",
          flush=True)
    while running:
        tick = time.monotonic()
        now = datetime.now(timezone.utc)
        for v in fleet:
            v.step(interval, rng)
            record = make_record(v, now, rng)
            counter += 1
            if frames and counter % args.frame_every == 0:
                record["frame_uri"] = frames.put(record, rng)
            payload, fault = inject_fault(record, rng, args.fault_rate)
            producer.produce(args.topic, key=v.vehicle_id.encode(), value=payload)
            sent += 1
            faults += fault is not None
            if rng.random() < args.duplicate_rate:
                producer.produce(args.topic, key=v.vehicle_id.encode(), value=payload)
                dups += 1
        producer.poll(0)

        if tick - last_report >= 10:
            print(f"[simulator] sent={sent} faults={faults} duplicates={dups}", flush=True)
            last_report = tick
        if args.duration_s and tick - started >= args.duration_s:
            break
        time.sleep(max(0.0, interval - (time.monotonic() - tick)))

    producer.flush(10)
    print(f"[simulator] stopped. sent={sent} faults={faults} duplicates={dups}", flush=True)


if __name__ == "__main__":
    main()

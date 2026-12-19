import json
import random
from datetime import datetime, timezone

import sensor_simulator as sim


def _fleet(n=5, seed=1):
    rng = random.Random(seed)
    return rng, [sim.Vehicle.spawn(i, rng) for i in range(n)]


def test_vehicles_stay_in_operating_area():
    rng, fleet = _fleet()
    lat_min, lat_max, lon_min, lon_max = sim.OPERATING_AREA
    for _ in range(5_000):
        for v in fleet:
            v.step(0.5, rng)
            assert lat_min <= v.lat <= lat_max
            assert lon_min <= v.lon <= lon_max
            assert 0 <= v.speed_mps <= 25
            assert 0 < v.battery_pct <= 100


def test_record_contract():
    rng, fleet = _fleet(1)
    rec = sim.make_record(fleet[0], datetime.now(timezone.utc), rng)
    assert rec["schema_version"] == 1
    assert set(rec) == {
        "schema_version", "event_id", "vehicle_id", "sensor_id", "event_ts", "lat", "lon", "alt_m",
        "speed_mps", "heading_deg", "temperature_c", "vibration_rms", "battery_pct", "frame_uri",
    }
    datetime.fromisoformat(rec["event_ts"])  # parses


def test_deterministic_with_seed():
    def run():
        rng, fleet = _fleet(3, seed=7)
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        return [sim.make_record(v, now, rng)["event_id"] for v in fleet]

    assert run() == run()


def test_no_fault_when_rate_zero():
    rng, fleet = _fleet(1)
    rec = sim.make_record(fleet[0], datetime.now(timezone.utc), rng)
    payload, fault = sim.inject_fault(rec, rng, fault_rate=0.0)
    assert fault is None
    assert json.loads(payload) == rec


def test_all_fault_types_are_produced():
    rng, fleet = _fleet(1)
    seen = set()
    for _ in range(2_000):
        rec = sim.make_record(fleet[0], datetime.now(timezone.utc), rng)
        payload, fault = sim.inject_fault(rec, rng, fault_rate=1.0)
        seen.add(fault)
        if fault == "malformed_json":
            try:
                json.loads(payload)
                raise AssertionError("malformed payload parsed")
            except json.JSONDecodeError:
                pass
    assert seen == set(sim.FAULT_TYPES)


def test_tiny_png_is_valid():
    png = sim.tiny_png(8, 4, (10, 20, 30))
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert png[12:16] == b"IHDR"
    assert png.endswith(b"IEND\xaeB`\x82")

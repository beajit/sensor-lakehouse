"""Spark-level tests: simulator output -> schema -> data-quality rules.

Skipped automatically when pyspark or a Java runtime is unavailable.
"""

import json
import random
import shutil
from datetime import datetime, timedelta, timezone

import pytest
from common.quality_rules import build_rules

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java runtime not available", allow_module_level=True)

import sensor_simulator as sim  # noqa: E402
from common.quality_rules import with_dq_reasons  # noqa: E402
from common.schemas import TELEMETRY_SCHEMA_V1  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

EXPECTED_REASON = {
    "invalid_coordinates": "invalid_coordinates",
    "missing_event_ts": "missing_event_ts",
    "negative_battery": "battery_out_of_range",
    "outside_geofence": "outside_geofence",
    "future_event_ts": "future_event_ts",
    "too_late": "event_too_late",
    "malformed_json": "missing_event_id",
}


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("dq-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _evaluate(spark, payloads):
    df = spark.createDataFrame([(p,) for p in payloads], "payload string")
    parsed = df.withColumn("r", F.from_json("payload", TELEMETRY_SCHEMA_V1)).select("payload", "r.*")
    return [r["dq_reasons"] for r in with_dq_reasons(parsed).select("dq_reasons").collect()]


def test_rule_names_are_unique_and_nonempty():
    rules = build_rules()
    assert len(rules) == len(set(rules))
    assert all(isinstance(p, str) and p.strip() for p in rules.values())


def test_clean_simulator_records_pass(spark):
    rng = random.Random(3)
    fleet = [sim.Vehicle.spawn(i, rng) for i in range(10)]
    now = datetime.now(timezone.utc)
    payloads = [json.dumps(sim.make_record(v, now, rng)) for v in fleet]
    assert all(reasons == [] for reasons in _evaluate(spark, payloads))


def test_late_but_valid_passes(spark):
    rng = random.Random(4)
    v = sim.Vehicle.spawn(0, rng)
    rec = sim.make_record(v, datetime.now(timezone.utc) - timedelta(minutes=30), rng)
    assert _evaluate(spark, [json.dumps(rec)]) == [[]]


@pytest.mark.parametrize("fault", sorted(EXPECTED_REASON))
def test_injected_faults_are_caught(spark, fault):
    rng = random.Random(5)
    v = sim.Vehicle.spawn(0, rng)
    for _ in range(500):  # draw until the requested fault type is produced
        rec = sim.make_record(v, datetime.now(timezone.utc), rng)
        payload, got = sim.inject_fault(rec, rng, fault_rate=1.0)
        if got == fault:
            break
    else:
        pytest.fail(f"fault {fault} not produced")
    (reasons,) = _evaluate(spark, [payload.decode()])
    assert EXPECTED_REASON[fault] in reasons, reasons

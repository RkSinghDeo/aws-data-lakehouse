"""Run the three Glue scripts against real Iceberg tables on local disk.

awsglue only exists inside Glue, so it is replaced with small stand-ins. Spark
and Iceberg are real. Spark downloads the Iceberg jar on first use, so this only
runs when ICEBERG_TESTS=1 (CI sets it).
"""

import json
import os
import runpy
import sys
import types
from pathlib import Path

import pytest

if os.environ.get("ICEBERG_TESTS") != "1":
    pytest.skip("set ICEBERG_TESTS=1 to run", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import StructType  # noqa: E402

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1"
JOBS = Path(__file__).resolve().parents[2] / "glue_jobs"
SCHEMA = "event_id string, event_time string, event_type string, user_id string, amount double"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", ICEBERG)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.type", "hadoop")
        .config("spark.sql.catalog.glue_catalog.warehouse", str(warehouse))
        .getOrCreate()
    )
    for layer in ("bronze", "silver", "gold"):
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS glue_catalog.lake_{layer}")
    yield session
    session.stop()


@pytest.fixture
def run_job(spark, monkeypatch, tmp_path):
    """Return run(job_name, new_events). new_events is what the bookmark lets through."""
    state = {"events": []}

    class DynamicFrame:
        def toDF(self):
            if not state["events"]:
                return spark.createDataFrame([], StructType([]))
            path = tmp_path / f"batch-{len(list(tmp_path.iterdir()))}.json"
            path.write_text("\n".join(json.dumps(e) for e in state["events"]))
            return spark.read.schema(SCHEMA).json(str(path))

    class GlueContext:
        def __init__(self, _sc):
            self.spark_session = spark
            self.create_dynamic_frame = types.SimpleNamespace(
                from_options=lambda **_: DynamicFrame()
            )

    class Job:
        def __init__(self, _ctx): ...
        def init(self, *_): ...
        def commit(self): ...

    args = {
        "JOB_NAME": "test", "DATABASE": "lake", "ENV": "test",
        "BRONZE_BUCKET": "b", "SILVER_BUCKET": "s", "GOLD_BUCKET": "g",
    }
    stand_ins = {
        "awsglue": {},
        "awsglue.context": {"GlueContext": GlueContext},
        "awsglue.job": {"Job": Job},
        "awsglue.transforms": {},
        "awsglue.utils": {"getResolvedOptions": lambda _argv, names: {n: args[n] for n in names}},
    }
    for name, attrs in stand_ins.items():
        module = types.ModuleType(name)
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr("pyspark.context.SparkContext", lambda: spark.sparkContext)

    def run(job, events=()):
        state["events"] = list(events)
        runpy.run_path(str(JOBS / f"{job}.py"), run_name="glue_job")

    return run


def event(event_id, amount, day="2026-01-01"):
    return {
        "event_id": event_id, "event_time": f"{day} 10:00:00",
        "event_type": "purchase", "user_id": "u1", "amount": amount,
    }


def test_second_run_adds_to_the_tables_instead_of_replacing_them(spark, run_job):
    def rows(table, cols):
        return sorted(tuple(r) for r in spark.table(f"glue_catalog.lake_{table}").select(*cols).collect())

    def run_all(events=()):
        run_job("bronze_ingestion", events)
        run_job("silver_transform")
        run_job("gold_aggregation")

    run_all([event("e1", 10.0), event("e2", 20.0)])
    assert rows("silver.events", ["event_id", "amount"]) == [("e1", 10.0), ("e2", 20.0)]

    # the bookmark only passes new files: e2 is corrected, e3 is new
    run_all([event("e2", 25.0), event("e3", 5.0, "2026-01-02")])
    assert spark.table("glue_catalog.lake_bronze.events").count() == 4
    assert rows("silver.events", ["event_id", "amount"]) == [("e1", 10.0), ("e2", 25.0), ("e3", 5.0)]
    assert [r[1:] for r in rows("gold.daily_event_summary", ["event_date", "event_count", "total_amount"])] == [
        (2, 35.0), (1, 5.0),
    ]

    # nothing new arrived: every table stays as it was
    run_all()
    assert spark.table("glue_catalog.lake_bronze.events").count() == 4
    assert spark.table("glue_catalog.lake_silver.events").count() == 3
    assert spark.table("glue_catalog.lake_gold.daily_event_summary").count() == 2

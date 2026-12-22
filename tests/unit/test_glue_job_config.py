"""Guards against the two mistakes that lost data or stopped the jobs starting."""

import json
from pathlib import Path

import aws_cdk as cdk
from aws_cdk import assertions

from infrastructure.stacks.lakehouse_stack import LakehouseStack

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = sorted((ROOT / "glue_jobs").glob("*.py"))


def test_scripts_never_replace_a_table():
    for script in SCRIPTS:
        assert "createOrReplace()" not in script.read_text(), script.name


def test_scripts_do_not_set_the_static_extensions_setting():
    for script in SCRIPTS:
        assert 'conf.set("spark.sql.extensions"' not in script.read_text(), script.name


def test_every_glue_job_turns_on_iceberg_at_startup():
    template = assertions.Template.from_stack(LakehouseStack(cdk.App(), "Test"))
    jobs = template.find_resources("AWS::Glue::Job")
    assert len(jobs) == 3
    for name, job in jobs.items():
        conf = json.dumps(job["Properties"]["DefaultArguments"]["--conf"])
        assert "IcebergSparkSessionExtensions" in conf, name
        assert "glue_catalog.warehouse=s3://" in conf, name

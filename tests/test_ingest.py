"""Tests for the ingestion microservice (HDFS replaced by tests/fake_hdfs.py)."""

import importlib
import json
import sys
from pathlib import Path

import pytest

FAKE_HDFS = Path(__file__).with_name("fake_hdfs.py")


@pytest.fixture()
def service(tmp_path, source_file, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("FAKE_HDFS_ROOT", str(tmp_path / "hdfs"))
    monkeypatch.setenv("HDFS_CMD", str(FAKE_HDFS))
    (tmp_path / "data" / "source").mkdir(parents=True)
    (tmp_path / "data" / "source" / "household_power_consumption.txt").write_text(source_file.read_text())
    import ingest_service

    module = importlib.reload(ingest_service)
    module.download_source()  # file is present, so nothing is downloaded
    module.split_into_monthly_files()
    return module


def test_split_creates_one_file_per_month(service):
    files = sorted(p.name for p in service.LANDING_DIR.glob("*.csv"))
    assert files == ["2006-12.csv", "2007-01.csv", "2007-02.csv", "2007-03.csv"]
    first_line = (service.LANDING_DIR / "2007-01.csv").read_text().splitlines()[0]
    assert first_line.split(";") == service.EXPECTED_HEADER


def test_ingest_writes_partition_and_manifest(service, tmp_path):
    result = service.ingest_month("2007-01")
    assert result["status"] == "ingested"
    assert result["rows"] == 3 * 1440
    part = tmp_path / "hdfs" / "datalake/raw/household_power/year=2007/month=01"
    assert (part / "2007-01.csv").exists()
    manifest = json.loads((part / "_manifest.json").read_text())
    assert manifest["sha256"] == result["sha256"]
    assert manifest["rows_with_missing_values"] > 0


def test_ingest_is_idempotent(service):
    first = service.ingest_month("2007-02")
    second = service.ingest_month("2007-02")
    assert first["status"] == "ingested"
    assert second["status"] == "already_ingested"
    assert second["sha256"] == first["sha256"]


def test_month_outside_dataset(service):
    assert service.ingest_month("2005-01")["status"] == "no_data"
    status = service.month_status("2005-01")
    assert status == {"month": "2005-01", "available_in_source": False, "ingested": False, "rows": None}


def test_status_after_ingest(service):
    assert service.month_status("2007-03")["ingested"] is False
    service.ingest_month("2007-03")
    assert service.month_status("2007-03")["ingested"] is True


def test_wrong_header_is_rejected(service):
    bad = service.LANDING_DIR / "2007-01.csv"
    lines = bad.read_text().splitlines()
    bad.write_text("\n".join(["a;b;c"] + lines[1:]))
    with pytest.raises(service.IngestError):
        service.ingest_month("2007-01")

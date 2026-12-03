import json
import subprocess
from types import SimpleNamespace

import pytest

from overture_osm import pbf_to_parquet
from overture_osm.pbf_to_parquet import PbfToParquetJob

INPUT = "s3://bucket/in/planet-history.osm.pbf"
OUTPUT = "s3://bucket/out/"
PARAMS = json.dumps({"input_s3_path": INPUT, "output_s3_path": OUTPUT})


class FakeCommands:
    """Stands in for subprocess.Popen: records commands and replays canned output."""

    def __init__(self, monkeypatch, tmp_path, returncodes=None, lines=None):
        self.calls = []
        self.returncodes = returncodes or {}
        self.lines = lines or {}
        self.tmp_path = tmp_path
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(subprocess, "Popen", self._popen)

    def _popen(self, command, **kwargs):
        self.calls.append((command, kwargs))
        tool = command[0]
        if tool == "s5cmd" and self.returncodes.get(tool, 0) == 0:
            (self.tmp_path / command[-1]).write_bytes(b"pbf")
        return FakeProcess(self.lines.get(tool, []), self.returncodes.get(tool, 0))


class FakeProcess:
    def __init__(self, lines, returncode):
        self.stdout = iter(lines)
        self.returncode = returncode

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture(autouse=True)
def no_endpoint(monkeypatch):
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.setattr(pbf_to_parquet, "resource", None)


def test_runs_copy_then_convert(monkeypatch, tmp_path):
    fake = FakeCommands(monkeypatch, tmp_path)

    PbfToParquetJob().run(PARAMS)

    commands = [command for command, _ in fake.calls]
    assert commands == [
        ["s5cmd", "cp", INPUT, "./planet-history.osm.pbf"],
        [
            "osm-pbf-parquet",
            "--input",
            "planet-history.osm.pbf",
            "--output",
            OUTPUT,
        ],
    ]
    for _, kwargs in fake.calls:
        assert not kwargs.get("shell")
        assert kwargs["stderr"] == subprocess.STDOUT


def test_endpoint_url_is_passed_to_s5cmd(monkeypatch, tmp_path):
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    fake = FakeCommands(monkeypatch, tmp_path)

    PbfToParquetJob().run(PARAMS)

    assert fake.calls[0][0] == [
        "s5cmd",
        "--endpoint-url",
        "http://localhost:4566",
        "cp",
        INPUT,
        "./planet-history.osm.pbf",
    ]
    assert "--endpoint-url" not in fake.calls[1][0]


def test_failed_copy_fails_job_and_skips_conversion(monkeypatch, tmp_path):
    fake = FakeCommands(monkeypatch, tmp_path, returncodes={"s5cmd": 1})

    with pytest.raises(subprocess.CalledProcessError) as excinfo:
        PbfToParquetJob().run(PARAMS)

    assert excinfo.value.returncode == 1
    assert [c[0][0] for c in fake.calls] == ["s5cmd"]


def test_failed_conversion_fails_job(monkeypatch, tmp_path):
    FakeCommands(monkeypatch, tmp_path, returncodes={"osm-pbf-parquet": 3})

    with pytest.raises(subprocess.CalledProcessError) as excinfo:
        PbfToParquetJob().run(PARAMS)

    assert excinfo.value.returncode == 3
    assert excinfo.value.cmd[0] == "osm-pbf-parquet"


def test_output_is_streamed_line_by_line(monkeypatch, tmp_path, capsys):
    FakeCommands(
        monkeypatch,
        tmp_path,
        lines={
            "s5cmd": ["cp done\n"],
            "osm-pbf-parquet": ["10% converted\n", "90% converted\n"],
        },
    )

    PbfToParquetJob().run(PARAMS)

    out = capsys.readouterr().out
    assert f"  input_s3_path: {INPUT}" in out
    assert f"  output_s3_path: {OUTPUT}" in out
    assert "cp done\n" in out
    assert "10% converted\n90% converted\n" in out
    assert "Completed PBF to parquet conversion" in out


def test_trailing_slash_in_input_keeps_basename(monkeypatch, tmp_path):
    fake = FakeCommands(monkeypatch, tmp_path)
    params = json.dumps({"input_s3_path": INPUT + "/", "output_s3_path": OUTPUT})

    PbfToParquetJob().run(params)

    assert fake.calls[0][0][-1] == "./planet-history.osm.pbf"


@pytest.mark.parametrize(
    "params",
    [
        "not json",
        None,
        "[]",
        "{}",
        json.dumps({"input_s3_path": INPUT}),
        json.dumps({"output_s3_path": OUTPUT}),
        json.dumps({"input_s3_path": "", "output_s3_path": OUTPUT}),
        json.dumps({"input_s3_path": 1, "output_s3_path": OUTPUT}),
        json.dumps({"input_s3_path": "/", "output_s3_path": OUTPUT}),
    ],
)
def test_bad_params_fail_before_running_anything(monkeypatch, tmp_path, params):
    fake = FakeCommands(monkeypatch, tmp_path)

    with pytest.raises(ValueError):
        PbfToParquetJob().run(params)

    assert fake.calls == []


def test_resource_usage_is_logged_when_available(monkeypatch, tmp_path, capsys):
    usage = SimpleNamespace(ru_maxrss=2048, ru_utime=12.4, ru_stime=1.2)
    fake_resource = SimpleNamespace(RUSAGE_CHILDREN=-1, getrusage=lambda who: usage)
    monkeypatch.setattr(pbf_to_parquet, "resource", fake_resource)
    FakeCommands(monkeypatch, tmp_path)

    PbfToParquetJob().run(PARAMS)

    assert "max RSS 2 MiB, user CPU 12s, system CPU 1s" in capsys.readouterr().out

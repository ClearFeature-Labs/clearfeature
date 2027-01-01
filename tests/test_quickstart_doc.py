"""The quickstart's code and data are checked from the document itself.

The feature code, registry, golden cases and sample rows are read out of
``docs/20_feature_project_quickstart.md`` and run through ``fsctl validate`` and
``fsctl test`` in a freshly scaffolded project, so an edit that makes them inconsistent
fails here. The sample rows of steps 4 and 7 are checked for shape and consistency. The
commands as written in the document, and every command of steps 5-8 (publishing, image,
ingest, materialize, training dataset, online), are not run by this test.
"""

import json
import re
import sys
from datetime import datetime
from pathlib import Path

import yaml

from fintech_feature_platform.api.jsonl_ingestion import JsonlReportRow
from fintech_feature_platform.cli.fsctl import main

_DOC = Path(__file__).resolve().parents[1] / "docs" / "20_feature_project_quickstart.md"


def _block_after(marker: str) -> str:
    """The body of the first fenced block that follows ``marker`` in the document."""
    text = _DOC.read_text(encoding="utf-8")
    assert marker in text, f"marker sentence not found in the quickstart: {marker!r}"
    start = text.index(marker) + len(marker)
    match = re.compile(r"```[a-z]*\n(.*?)\n```", re.DOTALL).search(text, start)
    assert match is not None, f"no fenced block after {marker!r}"
    return match.group(1) + "\n"


def _run(argv, capsys) -> tuple[int, dict]:
    code = main(argv)
    return code, json.loads(capsys.readouterr().out)


def _quickstart_project(tmp_path, capsys, monkeypatch) -> Path:
    project = tmp_path / "snapshot-ratio"
    code, out = _run(
        ["init", "--name", "snapshot-ratio", "--dir", str(project),
         "--package", "snapshot_ratio"],
        capsys,
    )
    assert code == 0 and out["ok"] is True
    package = project / "snapshot_ratio"
    replaced = {
        package / "features.py": "Replace `snapshot_ratio/features.py` with:",
        package / "registry" / "features_v1.yaml":
            "Replace `snapshot_ratio/registry/features_v1.yaml` with:",
        package / "tests" / "golden.yaml":
            "Add three tiny golden tests in `snapshot_ratio/tests/golden.yaml`:",
    }
    for path, marker in replaced.items():
        assert path.is_file(), f"fsctl init did not create {path.name}"
        path.write_text(_block_after(marker), encoding="utf-8")
    # Stand in for the documented `uv pip install -e .`: make the package importable.
    monkeypatch.syspath_prepend(str(project))
    for name in [m for m in sys.modules if m.startswith("snapshot_ratio")]:
        del sys.modules[name]
    monkeypatch.chdir(project)
    return project


def test_quickstart_project_validates_and_passes_its_golden_cases(
    tmp_path, capsys, monkeypatch
):
    _quickstart_project(tmp_path, capsys, monkeypatch)

    # Exactly the two documented commands, run from the project directory.
    code, out = _run(["validate"], capsys)
    assert code == 0 and out["valid"] is True
    assert out["features_count"] == 3

    code, out = _run(["test"], capsys)
    assert code == 0 and out["ok"] is True
    assert (out["passed"], out["total"]) == (3, 3)


def test_quickstart_sample_rows_produce_the_documented_result(
    tmp_path, capsys, monkeypatch
):
    project = _quickstart_project(tmp_path, capsys, monkeypatch)
    import snapshot_ratio.features as features

    credit = json.loads(_block_after("`data/credit.jsonl`:"))
    socdem = json.loads(_block_after("`data/socdem.jsonl`:"))
    observation = json.loads(_block_after("Create `data/observations.jsonl`:"))

    # One complete entity key, in the declared order, in all three files.
    registry = yaml.safe_load(
        (project / "snapshot_ratio" / "registry" / "features_v1.yaml").read_text("utf-8")
    )
    key_fields = registry["entities"]["application_snapshot"]["key_fields"]
    for key in (credit["entity_key"], socdem["entity_key"], observation["entity"]):
        assert list(key) == key_fields
    assert credit["entity_key"] == socdem["entity_key"] == observation["entity"]
    # Both rows are valid ingest rows (the shape `fsctl ingest` sends to the API).
    for row in (credit, socdem):
        JsonlReportRow.model_validate(row)

    # The observation is not earlier than the moment either report became available,
    # so the documented training dataset step can see both values.
    observed_at = datetime.fromisoformat(observation["observation_ts"])
    for row in (credit, socdem):
        available_at = datetime.fromisoformat(row["available_at"])
        # Ingest rejects a trusted availability time earlier than the event itself.
        assert datetime.fromisoformat(row["event_ts"]) <= available_at <= observed_at

    payment = features.active_monthly_payment(
        {"credit_bureau_report": credit["payload"]}, {}
    )
    income = features.monthly_income({"socdem_report": socdem["payload"]}, {})
    ratio = features.payment_to_income_ratio(
        {}, {"active_monthly_payment": payment, "monthly_income": income}
    )
    documented = dict(
        (name, float(value))
        for name, value in re.findall(
            r"^(\w+)\s*=\s*([\d.]+)$", _block_after("Expected result:"), re.MULTILINE
        )
    )
    assert documented == {
        "active_monthly_payment": payment,
        "monthly_income": income,
        "payment_to_income_ratio": ratio,
    }

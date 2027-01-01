"""The beta acceptance runner counts only checks that can fail."""

import dataclasses
import importlib.util
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_RUNNER_PATH = _ROOT / "scripts" / "run_beta_acceptance.py"
_LIMITATIONS = _ROOT / "docs" / "beta_acceptance" / "known_limitations.md"


def _load_runner():
    spec = importlib.util.spec_from_file_location("run_beta_acceptance", _RUNNER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run_runner(capsys, module=None) -> tuple[int, list[str]]:
    code = (module or _load_runner()).main([])
    return code, capsys.readouterr().out.splitlines()


def test_scale_triggers_are_a_watch_list_not_counted_checks(capsys):
    code, lines = _run_runner(capsys)

    assert code == 0
    verdicts = [line for line in lines if line.startswith(("[PASS]", "[FAIL]"))]
    # T1/T2/T3 are not measured by the runner, so no PASS/FAIL line may name them.
    assert not [line for line in verdicts if re.search(r"\bT[123]\b", line)]
    watch = [line for line in lines if line.startswith("[WATCH] ")]
    assert [line.split()[1] for line in watch] == ["T1:", "T2:", "T3:"]
    # The summary counts executable checks only and says the watch list is unverified.
    assert lines[-1].startswith(
        f"Beta acceptance: PASS ({len(verdicts)}/{len(verdicts)} checks, "
    )
    assert lines[-1].endswith(", 3 watch items not verified)")
    assert len(verdicts) == 44


def test_watch_list_matches_the_published_trigger_definitions(capsys):
    _, lines = _run_runner(capsys)
    # Each definition is one "- T<n>: ..." bullet line in the document.
    published = [
        line.removeprefix("- ")
        for line in _LIMITATIONS.read_text(encoding="utf-8").splitlines()
        if re.match(r"- T[123]: ", line)
    ]

    watch = [line.removeprefix("[WATCH] ") for line in lines if line.startswith("[WATCH] ")]
    assert len(watch) == 3
    assert watch == published


def _report_f3_ok(module, real, backend, event):
    result = real(backend, event)
    return dataclasses.replace(result, status="ok") if _is_f3(event) else result


def _write_f3_online(module, real, backend, event):
    result = real(backend, event)
    if _is_f3(event):
        backend.online.write("v", 1, module.FeatureResult(
            ref=module.FeatureRef("pd_score", 1),
            entity_key=module.EntityKey.from_mapping(event.entity.entity_key),
            value=0.5, data_ts=module._NOW, calc_ts=module._NOW,
        ))
    return result


def _emit_f3_offline_write(module, real, backend, event):
    result = real(backend, event)
    if _is_f3(event):
        backend.events.publish(
            module.FEATURE_WRITE_OFFLINE, event.entity.encoded(),
            SimpleNamespace(request_id=event.request_id),
        )
    return result


def _reject_everything(module, real, backend, event):
    return dataclasses.replace(real(backend, event), status="compute_failed")


def _is_f3(event) -> bool:
    return event.requested_features == ["pd_score"]


@pytest.mark.parametrize(
    "wrong_worker",
    [_report_f3_ok, _write_f3_online, _emit_f3_offline_write, _reject_everything],
)
def test_c8_fails_on_each_wrong_online_worker_outcome(capsys, wrong_worker):
    # One observable is altered per case around the real handler, so every clause of
    # C8 is shown to carry weight: F3 reported ok, F3 value written online, F3
    # offline-write event emitted, and the UDF control not computed.
    module = _load_runner()
    real = module.handle_feature_compute_requested
    module.handle_feature_compute_requested = (
        lambda backend, event: wrong_worker(module, real, backend, event)
    )

    code, lines = _run_runner(capsys, module)

    assert code == 1
    assert [line[:9] for line in lines if line.startswith("[FAIL]")] == ["[FAIL] C8"]


def test_c8_fails_when_the_online_planner_gate_lets_f3_through(capsys, monkeypatch):
    # Product-side negative case: the online worker's planner call no longer rejects the
    # model feature and plans its inputs instead, so the real handler completes the F3
    # request. A8/A9 call the planner directly and stay green; C8 alone must fail.
    from fintech_feature_platform.api import online_worker

    real_plan = online_worker.plan_features

    def permissive_plan(view_def, features, groups, *args, **kwargs):
        if features == ["pd_score"]:
            features = ["income", "debt"]
        return real_plan(view_def, features, groups, *args, **kwargs)

    monkeypatch.setattr(online_worker, "plan_features", permissive_plan)
    code, lines = _run_runner(capsys)

    assert code == 1
    assert [line[:9] for line in lines if line.startswith("[FAIL]")] == ["[FAIL] C8"]

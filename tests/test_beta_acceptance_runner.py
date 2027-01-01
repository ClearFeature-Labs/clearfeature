"""The beta acceptance runner counts only checks that can fail."""

import importlib.util
import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_RUNNER_PATH = _ROOT / "scripts" / "run_beta_acceptance.py"
_LIMITATIONS = _ROOT / "docs" / "beta_acceptance" / "known_limitations.md"


def _run_runner(capsys) -> tuple[int, list[str]]:
    spec = importlib.util.spec_from_file_location("run_beta_acceptance", _RUNNER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    code = module.main([])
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

"""Power of the exact McNemar test on the 29 free-form questions (scripts/agent_power.py)."""

import importlib.util
import json
from pathlib import Path

from fleet.agent.scoring import mcnemar_exact_p

ROOT = Path(__file__).parents[2]


def _load():
    spec = importlib.util.spec_from_file_location("agent_power", ROOT / "scripts" / "agent_power.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ap = _load()
CRIT = ap.critical_losses(200)


def test_critical_values_match_the_eval_mcnemar_test():
    """The rejection rule is exactly `mcnemar_exact_p < 0.05`, the test the eval reports."""
    for d in range(0, 41):
        for losses in range(d + 1):
            gains = d - losses
            rejects_for_gain = gains > losses and mcnemar_exact_p(losses, gains) < 0.05
            assert rejects_for_gain == (losses <= CRIT[d]), (d, losses)


def test_smallest_detectable_split_is_six_to_zero():
    assert CRIT[5] == -1 and CRIT[6] == 0  # 2 * 0.5**6 = 0.031 < 0.05, 2 * 0.5**5 = 0.0625
    assert mcnemar_exact_p(0, 3) == 0.25  # the ceiling at n = 29: all 3 baseline misses flipped


def test_exact_power_matches_seeded_simulation():
    for gain, loss in [(0.2, 0.0), (0.1, 0.04), (0.3, 0.1)]:
        exact = ap.power(29, gain, loss, CRIT)
        sim = ap.simulated_power(29, gain, loss, CRIT, reps=200_000, seed=0)
        assert abs(exact - sim) < 0.005, (gain, loss, exact, sim)


def test_power_is_deterministic():
    assert ap.power(29, 0.25, 0.0, CRIT) == ap.power(29, 0.25, 0.0, CRIT)
    assert ap.simulated_power(29, 0.25, 0.0, CRIT, 10_000, 1) == ap.simulated_power(
        29, 0.25, 0.0, CRIT, 10_000, 1
    )


def test_mde_is_the_threshold():
    """Best case (no losses): power at the MDE is >= 0.8 and one grid step below it is < 0.8."""
    assumption = "no_losses"
    out = ap.analyze(json.loads((ROOT / "results" / "agent_eval.json").read_text()))
    a = out["mde_at_n29"][assumption]
    mde, step = a["mde"], out["method"]["mde_grid_step"]
    gain, loss = ap.split(assumption, mde, out["inputs"])
    assert ap.power(29, gain, loss, CRIT) >= 0.8
    gain, loss = ap.split(assumption, round(mde - step, 6), out["inputs"])
    assert ap.power(29, gain, loss, CRIT) < 0.8


def test_committed_results_match_a_fresh_computation():
    committed = json.loads((ROOT / "results" / "agent_power.json").read_text())["numbers"]
    fresh = ap.analyze(json.loads((ROOT / "results" / "agent_eval.json").read_text()))
    assert json.loads(json.dumps(fresh)) == committed


def test_headline_facts():
    out = ap.analyze(json.loads((ROOT / "results" / "agent_eval.json").read_text()))
    assert out["inputs"]["baseline_passed"] == 26 and out["inputs"]["n"] == 29
    assert out["ceiling"]["max_gain_questions"] == 3
    assert out["ceiling"]["best_possible_mcnemar_p"] == 0.25
    for assumption in ("observed_discordance", "observed_gain_loss_ratio"):  # never reach 80% power at n = 29
        a = out["mde_at_n29"][assumption]
        assert a["mde"] is None and a["max_power"] < 0.8
        assert ap.power(29, *ap.split(assumption, a["at_effect"], out["inputs"]), CRIT) < 0.8
    assert out["mde_at_n29"]["no_losses"]["mde"] > out["ceiling"]["max_gain_points"] / 100

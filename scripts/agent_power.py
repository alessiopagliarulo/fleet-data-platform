"""Power of the agent eval's primary test: how big a gain could 29 paired questions detect?

The primary comparison (results/agent_eval.json) is Sonnet 5.5 semantic vs schema-only baseline on the 29
free-form test questions, scored lenient, tested with the two-sided exact McNemar test at alpha 0.05.
Each question is one paired binary outcome. Only discordant questions matter: "gain" (only semantic
right) with probability g, "loss" (only baseline right) with probability l. The true effect is g - l.

Power is computed by exact enumeration: the number of discordant questions D ~ Binomial(n, g + l), the
losses given D ~ Binomial(D, l / (g + l)), and the test rejects in favour of semantic when
mcnemar_exact_p(losses, gains) < 0.05 with gains > losses. A seeded Monte Carlo run checks each result.

No LLM calls: reads only results/agent_eval.json. Writes results/agent_power.json.
"""

import json
from fractions import Fraction
from functools import lru_cache

import numpy as np

from fleet.agent.scoring import mcnemar_exact_p
from fleet.config import REPO_ROOT
from fleet.pipelines.results import write_results

ALPHA = Fraction(1, 20)
TARGET_POWER = 0.8
N = 29
GRID_STEP = 0.001  # MDE search grid on the effect g - l
N_MAX = 1500  # sample-size search bound
TARGET_GAIN = 0.05  # "how many questions would a 5-point gain need"
SIM_REPS, SIM_SEED = 200_000, 0
ASSUMPTIONS = {
    "observed_discordance": "g + l fixed at the observed discordant rate (4/29); "
    "the effect g - l can be at most that",
    "observed_gain_loss_ratio": "g / l fixed at the observed 3 gains : 1 loss, so g + l = 2 x effect",
    "no_losses": "l = 0, every discordant question is a gain (best case for the test)",
}


def critical_losses(d_max: int, alpha: Fraction = ALPHA) -> list[int]:
    """k[d]: with d discordant questions the test rejects iff min(gains, losses) <= k[d]; -1 means never.

    Exact integers: 2 * sum_{i<=k} C(d, i) / 2**d < alpha.
    """
    out = []
    for d in range(d_max + 1):
        bound = alpha.numerator * 2**d
        k, tail, comb = -1, 0, 1  # comb = C(d, k + 1)
        while k + 1 <= d and 2 * (tail + comb) * alpha.denominator < bound:
            tail += comb
            k += 1
            comb = comb * (d - k) // (k + 1)
        out.append(k)
    return out


@lru_cache(maxsize=1)
def _log_factorials() -> np.ndarray:
    return np.concatenate([[0.0], np.cumsum(np.log(np.arange(1, N_MAX + 1)))])


def binom_pmf(n: int, p: float) -> np.ndarray:
    k = np.arange(n + 1)
    if p <= 0.0 or p >= 1.0:
        return (k == (0 if p <= 0.0 else n)).astype(float)
    lf = _log_factorials()
    return np.exp(lf[n] - lf[k] - lf[n - k] + k * np.log(p) + (n - k) * np.log1p(-p))


def reject_by_d(q_loss: float, crit: list[int], d_max: int) -> np.ndarray:
    """P(the test rejects for semantic | d discordant questions), d = 0..d_max."""
    return np.array(
        [binom_pmf(d, q_loss)[: crit[d] + 1].sum() if crit[d] >= 0 else 0.0 for d in range(d_max + 1)]
    )


def power(n: int, gain: float, loss: float, crit: list[int]) -> float:
    psi = gain + loss
    if psi <= 0.0:
        return 0.0
    return float(binom_pmf(n, psi) @ reject_by_d(loss / psi, crit, n))


def simulated_power(n: int, gain: float, loss: float, crit: list[int], reps: int, seed: int) -> float:
    x = np.random.default_rng(seed).multinomial(n, [gain, loss, max(0.0, 1.0 - gain - loss)], size=reps)
    gains, losses = x[:, 0], x[:, 1]
    return float(np.mean(losses <= np.asarray(crit)[gains + losses]))


def split(assumption: str, effect: float, inputs: dict) -> tuple[float, float]:
    """(g, l) for a true effect g - l under one of the ASSUMPTIONS."""
    if assumption == "observed_discordance":
        psi = inputs["discordant"] / inputs["n"]
        return (psi + effect) / 2, (psi - effect) / 2
    if assumption == "observed_gain_loss_ratio":
        r = inputs["only_semantic_right"] / inputs["only_baseline_right"]
        loss = effect / (r - 1)
        return r * loss, loss
    if assumption == "no_losses":
        return effect, 0.0
    raise ValueError(assumption)


def _valid(assumption: str, effect: float, inputs: dict) -> bool:
    gain, loss = split(assumption, effect, inputs)
    return loss >= -1e-12 and gain + loss <= 1.0 + 1e-12


@lru_cache(maxsize=1)
def _crit() -> list[int]:
    return critical_losses(N_MAX)


def mde(assumption: str, inputs: dict) -> dict:
    crit, effect, best = _crit(), GRID_STEP, (0.0, 0.0)
    while _valid(assumption, round(effect, 6), inputs):
        e = round(effect, 6)
        p = power(N, *split(assumption, e, inputs), crit)
        if p >= TARGET_POWER:
            sim = simulated_power(N, *split(assumption, e, inputs), crit, SIM_REPS, SIM_SEED)
            return {"mde": e, "mde_questions": round(e * N, 2), "power_at_mde": round(p, 4),
                    "simulated_power_at_mde": round(sim, 4)}  # fmt: skip
        best = max(best, (p, e))
        effect += GRID_STEP
    return {"mde": None, "max_power": round(best[0], 4), "at_effect": best[1],
            "note": "80% power is not reachable under this assumption at n = 29"}  # fmt: skip


def sample_size(assumption: str, inputs: dict, effect: float = TARGET_GAIN) -> dict:
    """Smallest n with power >= 0.8, and the n from which it stays >= 0.8 up to N_MAX (exact power saws)."""
    crit = _crit()
    gain, loss = split(assumption, effect, inputs)
    reject = reject_by_d(loss / (gain + loss), crit, N_MAX)
    powers = [float(binom_pmf(n, gain + loss) @ reject[: n + 1]) for n in range(1, N_MAX + 1)]
    ok = [p >= TARGET_POWER for p in powers]
    first = next((n for n, good in enumerate(ok, 1) if good), None)
    stays = next((n for n in range(1, N_MAX + 1) if all(ok[n - 1 :])), None)
    out = {
        "gain": round(gain, 6),
        "loss": round(loss, 6),
        "first_n": first,
        "n_from_which_power_stays": stays,
    }
    if first is not None:
        out["power_at_first_n"] = round(powers[first - 1], 4)
        out["simulated_power_at_first_n"] = round(
            simulated_power(first, gain, loss, crit, SIM_REPS, SIM_SEED), 4
        )
    return out


def analyze(agent_eval: dict) -> dict:
    ff = agent_eval["sets"]["free_form"]["results"]["claude-sonnet-5-5"]
    pair = ff["semantic_vs_baseline"]["lenient"]
    inputs = {
        "source": "results/agent_eval.json",
        "source_git_sha": agent_eval["git_sha"],
        "comparison": "free_form, claude-sonnet-5-5, semantic vs baseline, lenient scoring",
        "n": pair["n"],
        "baseline_passed": ff["baseline"]["passed"],
        "semantic_passed": ff["semantic"]["passed"],
        "only_semantic_right": pair["only_semantic_right"],
        "only_baseline_right": pair["only_baseline_right"],
        "discordant": pair["only_semantic_right"] + pair["only_baseline_right"],
        "observed_mcnemar_p": pair["mcnemar_p"],
    }
    assert inputs["n"] == N
    max_gain = inputs["n"] - inputs["baseline_passed"]
    return {
        "method": {
            "design": "paired binary outcomes, one run per question",
            "test": "two-sided exact McNemar (binomial on discordant pairs), alpha 0.05, "
            "rejects only when p < 0.05",
            "power": "exact enumeration; counts only rejections in favour of semantic; target 0.8",
            "check": f"Monte Carlo, numpy default_rng seed {SIM_SEED}, {SIM_REPS} reps",
            "mde_grid_step": GRID_STEP,
            "sample_size_search_bound": N_MAX,
            "assumptions": ASSUMPTIONS,
        },
        "inputs": inputs,
        "ceiling": {
            "max_gain_questions": max_gain,
            "max_gain_points": round(100 * max_gain / inputs["n"], 1),
            "best_possible_mcnemar_p": mcnemar_exact_p(0, max_gain),
            "note": f"even if semantic fixed all {max_gain} baseline misses and broke nothing, "
            f"McNemar p would be {mcnemar_exact_p(0, max_gain)}: "
            f"no improvement over this baseline is detectable at n = {inputs['n']}",
        },
        "mde_at_n29": {a: mde(a, inputs) for a in ASSUMPTIONS},
        "n_for_5_point_gain": {a: sample_size(a, inputs) for a in ASSUMPTIONS},
    }


def main() -> None:
    agent_eval = json.loads((REPO_ROOT / "results" / "agent_eval.json").read_text())
    numbers = analyze(agent_eval)
    path = write_results(
        "agent_power", "schema-only baseline, Sonnet 5.5, 29 free-form questions: 26/29", numbers
    )
    print(json.dumps(numbers, indent=2))
    print(f"wrote {path}")


if __name__ == "__main__":
    main()

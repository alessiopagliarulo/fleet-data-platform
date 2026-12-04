"""Eval scoring: result-set comparison and bootstrap confidence intervals."""

import math
from decimal import Decimal
from itertools import permutations

import numpy as np
import sqlglot
from sqlglot import exp

REL_TOL = 1e-4
BOOTSTRAP_RESAMPLES = 10_000
SEED = 20241


def has_order_by(sql: str) -> bool:
    tree = sqlglot.parse_one(sql, read="tsql")
    return isinstance(tree, exp.Select) and tree.args.get("order") is not None


def _cell_equal(a, b) -> bool:
    a_num = isinstance(a, int | float | Decimal) and not isinstance(a, bool)
    b_num = isinstance(b, int | float | Decimal) and not isinstance(b, bool)
    if a_num and b_num:
        return math.isclose(float(a), float(b), rel_tol=REL_TOL, abs_tol=1e-9)
    if isinstance(a, str) and isinstance(b, str):
        return a.strip() == b.strip()
    return a == b


def _row_equal(r1, r2) -> bool:
    return len(r1) == len(r2) and all(_cell_equal(a, b) for a, b in zip(r1, r2, strict=True))


def same_result(gold: list[list], got: list[list], ordered: bool) -> bool:
    """Execution accuracy: same rows (column names ignored; order ignored unless `ordered`)."""
    if len(gold) != len(got):
        return False
    if ordered:
        return all(_row_equal(g, r) for g, r in zip(gold, got, strict=True))
    remaining = list(got)
    for g in gold:  # greedy match; fine for <= 1000 rows
        for i, r in enumerate(remaining):
            if _row_equal(g, r):
                del remaining[i]
                break
        else:
            return False
    return True


def contains_result(gold: list[list], got: list[list], ordered: bool) -> bool:
    """Lenient execution accuracy: every gold column appears in `got` (extra columns allowed).

    Tries each way to pick len(gold columns) columns out of `got` and compares with same_result.
    """
    if same_result(gold, got, ordered):
        return True
    if not gold or len(gold) != len(got):
        return False
    k, n = len(gold[0]), len(got[0])
    # shortcut: brute force over column picks, fine for the <= 8-column results the agent returns;
    # past that we fall back to strict, upgrade to per-column value matching if wider results appear.
    if n <= k or n > 8:
        return False
    return any(
        same_result(gold, [[r[i] for i in pick] for r in got], ordered) for pick in permutations(range(n), k)
    )


def bootstrap_ci(values: list[float], seed: int = SEED, resamples: int = BOOTSTRAP_RESAMPLES):
    """Mean and 95% percentile bootstrap CI. Returns (None, None, None) for no data."""
    if not values:
        return None, None, None
    arr = np.asarray(values, dtype=float)
    rng = np.random.default_rng(seed)
    means = arr[rng.integers(0, len(arr), size=(resamples, len(arr)))].mean(axis=1)
    lo, hi = np.percentile(means, [2.5, 97.5])
    return float(arr.mean()), float(lo), float(hi)


Z95 = 1.959963984540054


def wilson_ci(passed: int, n: int, z: float = Z95) -> tuple[float, float]:
    """Wilson score interval for a pass rate. Stays inside [0, 1] and is not zero-width at 0/n or n/n."""
    if n == 0:
        return math.nan, math.nan
    p = passed / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, centre - half), min(1.0, centre + half)


def mcnemar_exact_p(only_a: int, only_b: int) -> float:
    """Two-sided exact McNemar test: a binomial test on the questions where the two setups disagree."""
    k, n = min(only_a, only_b), only_a + only_b
    if n == 0:
        return 1.0
    tail = sum(math.comb(n, i) for i in range(k + 1)) / 2**n
    return min(1.0, 2 * tail)


def paired_diff_ci(both: int, only_a: int, only_b: int, neither: int, z: float = Z95):
    """Difference in pass rate (b - a) on the same questions, with Newcombe's hybrid score CI (method 10).

    Newcombe (1998), Statistics in Medicine 17:2635. Built from the two Wilson intervals and the
    correlation of the paired outcomes; behaves well for small n and rates near 0 or 1.
    """
    n = both + only_a + only_b + neither
    if n == 0:
        return math.nan, math.nan, math.nan
    p_a, p_b = (both + only_a) / n, (both + only_b) / n
    l_a, u_a = wilson_ci(both + only_a, n, z)
    l_b, u_b = wilson_ci(both + only_b, n, z)
    denom = (both + only_a) * (only_b + neither) * (both + only_b) * (only_a + neither)
    phi = (both * neither - only_a * only_b) / math.sqrt(denom) if denom else 0.0
    d = p_b - p_a
    lower = (p_b - l_b) ** 2 - 2 * phi * (p_b - l_b) * (u_a - p_a) + (u_a - p_a) ** 2
    upper = (u_b - p_b) ** 2 - 2 * phi * (u_b - p_b) * (p_a - l_a) + (p_a - l_a) ** 2
    return d, max(-1.0, d - math.sqrt(max(lower, 0.0))), min(1.0, d + math.sqrt(max(upper, 0.0)))

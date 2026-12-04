"""Generate eval/generated_questions.yaml and eval/generated_audit.yaml from semantic/metrics.yaml.

Each candidate's gold SQL (compile_request output) is run once against the warehouse and dropped if it
returns no rows, a NULL value, more than MAX_ROWS rows, or (for top-N questions) a tie that would make
the ranking ambiguous. Deterministic: same seed, same data, same files.

Needs the warehouse with all of 2024 loaded. Refuses to overwrite an audit file Alessio has started.
"""

import argparse
import math
import random
import sys

import yaml

from fleet.agent.question_gen import SEED, SHAPES, candidates, describe, gold_sql, rendered_gold
from fleet.agent.scoring import REL_TOL
from fleet.agent.tools import execute
from fleet.config import REPO_ROOT

OUT = REPO_ROOT / "eval" / "generated_questions.yaml"
AUDIT = REPO_ROOT / "eval" / "generated_audit.yaml"
AUDIT_SIZE = 20
MAX_ROWS = 300
MAX_TRIES = 200  # per shape, guards against a shape that can never validate

AUDIT_HEADER = """\
# Audit of generated eval questions: {n} picked at random (seed {seed}) from generated_questions.yaml,
# chosen so every question shape and every metric appears at least once.
#
# The SQL is produced by the semantic layer compiler, so it is right for its request by construction.
# The one thing to check: does the question ask for exactly what `means` says?
#   - same metric, same dates, same filters, same rows (one number / one row per X / top N)?
#   - would a careful analyst read the question that way, with no other sensible reading?
# If yes, change `reviewed: false` to `reviewed: true`.
# If no, leave it false and write what is wrong in `note:`. The eval reports how many passed.
"""


def validate(g, sql: str, params: dict) -> str | None:
    """Return a reason to drop the candidate, or None if it is usable."""
    req = g.request
    if req.order:  # fetch one extra row to detect a tie at the cut-off
        sql = sql.replace(f"TOP ({req.limit})", f"TOP ({req.limit + 1})", 1)
    _, rows = execute(sql, params)
    if not rows:
        return "no rows"
    if len(rows) > MAX_ROWS:
        return "too many rows"
    if any(r[-1] is None for r in rows):
        return "NULL value"
    if (req.group_by or req.grain) and len(rows) < 2:
        return "one-row table"
    if req.order:
        if len(rows) <= req.limit:
            return "fewer rows than N"
        values = [float(r[-1]) for r in rows]
        if any(math.isclose(x, y, rel_tol=REL_TOL) for x, y in zip(values, values[1:], strict=False)):
            return "near-tie in ranking"  # within the scorer's tolerance, so order could flip
    return None


def coverage_sample(rows: list[dict], size: int, rng: random.Random) -> list[dict]:
    """Random sample that first covers every shape and every metric at least once, then fills at random.

    Wording errors come from templates, so a plain random 20 could miss a whole shape or metric phrase.
    """
    pool = rows[:]
    rng.shuffle(pool)
    picked: list[dict] = []
    need = {("shape", r["shape"]) for r in rows} | {("metric", r["request"]["metric"]) for r in rows}
    for r in pool:
        keys = {("shape", r["shape"]), ("metric", r["request"]["metric"])}
        if keys & need:
            picked.append(r)
            need -= keys
    picked += [r for r in pool if r not in picked][: size - len(picked)]
    return picked[:size]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--force", action="store_true", help="overwrite an audit file that has reviews")
    args = ap.parse_args()
    if AUDIT.exists() and not args.force:
        done = [a for a in yaml.safe_load(AUDIT.read_text()) or [] if a.get("reviewed")]
        if done:
            print(
                f"{AUDIT} already has {len(done)} reviewed rows; pass --force to overwrite.", file=sys.stderr
            )
            return 1

    rng = random.Random(SEED)  # noqa: S311 - reproducible sampling, not security
    kept, seen, drops = [], set(), {}
    for shape, target in SHAPES.items():
        got, stream = 0, candidates(rng, shape)
        for _ in range(MAX_TRIES):
            if got == target:
                break
            g = next(stream)
            if g.key() in seen:
                continue
            seen.add(g.key())
            if reason := validate(g, *gold_sql(g)):
                drops[reason] = drops.get(reason, 0) + 1
                continue
            got += 1
            kept.append(g)
        print(f"{shape}: {got}/{target}", flush=True)

    rows = []
    for i, g in enumerate(kept, 1):
        rows.append(
            {
                "id": f"g{i:03d}",
                "question": g.question,
                "gold_sql": rendered_gold(g) + "\n",
                "request": g.request.model_dump(mode="json", exclude_defaults=True),
                "answer_type": g.answer_type,
                "ordered": g.ordered,
                "shape": g.shape,
                "tags": [g.request.metric, g.shape],
                "split": "test",
            }
        )
    header = (
        "# GENERATED by scripts/gen_eval_questions.py from semantic/metrics.yaml. Do not edit by hand.\n"
        "# gold_sql is the semantic compiler's output for `request`. Audit: generated_audit.yaml.\n"
    )
    OUT.write_text(header + yaml.safe_dump(rows, sort_keys=False, width=120, allow_unicode=True))

    sample = coverage_sample(rows, AUDIT_SIZE, random.Random(SEED + 1))  # noqa: S311
    by_id = {g_row["id"]: g for g_row, g in zip(rows, kept, strict=True)}
    audit = [
        {
            "id": r["id"],
            "question": r["question"],
            "means": describe(by_id[r["id"]].request),
            "reviewed": False,
            "note": "",
        }
        for r in sorted(sample, key=lambda r: r["id"])
    ]
    AUDIT.write_text(
        AUDIT_HEADER.format(n=AUDIT_SIZE, seed=SEED + 1)
        + "\n"
        + yaml.safe_dump(audit, sort_keys=False, width=1000, allow_unicode=True).replace(
            "\n- id:", "\n\n- id:"
        )
    )
    print(f"wrote {len(rows)} questions to {OUT.name}, {AUDIT_SIZE} to {AUDIT.name}; dropped: {drops}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

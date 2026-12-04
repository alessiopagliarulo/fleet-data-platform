"""Score the analytics agent on eval/questions.yaml.

Writes results/agent_eval.json and results/agent_eval_questions.jsonl.
Needs ANTHROPIC_API_KEY and the SQL Server warehouse with data loaded.
"""

import argparse
import json
import shutil
import subprocess
import sys
from datetime import UTC, datetime

import yaml

from fleet.agent import answer
from fleet.agent.scoring import bootstrap_ci, contains_result, has_order_by, same_result
from fleet.agent.tools import execute
from fleet.config import REPO_ROOT, get_settings

QUESTIONS = REPO_ROOT / "eval" / "questions.yaml"
RESULTS = REPO_ROOT / "results"
BASELINE_DESC = "schema-only prompt: tools describe_table and run_sql, no semantic layer"

# USD per million tokens: {model: (input, output)}. None = not confirmed. The pricing page
# (anthropic.com/pricing -> claude.com/pricing) did not list claude-sonnet-5-5 when this was written,
# so cost is reported as null. Fill this in from the pricing page, never from memory.
PRICES: dict[str, tuple[float, float] | None] = {"claude-sonnet-5-5": None}


def judge(q: dict, error: str | None, sql: str, rows) -> tuple[bool, bool, str | None]:
    """Return (strict, lenient, gold_error). gold_error is set when the gold SQL itself failed to run.

    strict: same rows and columns as gold. lenient: gold's columns all present, extra columns allowed.
    """
    if q["answer_type"] == "refuse":
        ok = error is None and not sql.strip()
        return ok, ok, None
    try:
        _, gold_rows = execute(q["gold_sql"], None)
    except Exception as e:  # noqa: BLE001
        return False, False, f"{type(e).__name__}: {e}"
    if error or not sql:
        return False, False, None
    ordered = has_order_by(q["gold_sql"])
    return same_result(gold_rows, rows, ordered), contains_result(gold_rows, rows, ordered), None


def run_mode(questions: list[dict], mode: str) -> list[dict]:
    records = []
    for i, q in enumerate(questions, 1):
        got = answer(q["question"], mode)
        passed, lenient, gold_error = judge(q, got.error, got.sql, got.rows)
        print(f"[{mode} {i}/{len(questions)}] {q['id']} {'PASS' if lenient else 'FAIL'}", flush=True)
        records.append(
            {
                "id": q["id"],
                "mode": mode,
                "reviewed": q["reviewed"],
                "split": q["split"],
                "tags": q.get("tags", []),
                "passed": passed,
                "passed_lenient": lenient,
                "gold_error": gold_error,
                "latency_ms": got.latency_ms,
                "input_tokens": got.input_tokens,
                "output_tokens": got.output_tokens,
                "agent_error": got.error,
                "answer": got.answer,
                "sql": got.sql,
            }
        )
    return records


def summarize(records: list[dict], model: str) -> dict:
    scored = [r for r in records if not r["gold_error"]]
    acc, lo, hi = bootstrap_ci([float(r["passed_lenient"]) for r in scored])
    strict, _, _ = bootstrap_ci([float(r["passed"]) for r in scored])
    tokens_in = sum(r["input_tokens"] for r in scored)
    tokens_out = sum(r["output_tokens"] for r in scored)
    price = PRICES.get(model)
    cost = None
    if price and scored:
        cost = (tokens_in * price[0] + tokens_out * price[1]) / 1e6 / len(scored) * 100
    return {
        "n": len(scored),
        "accuracy": acc,
        "ci95": [lo, hi],
        "accuracy_strict": strict,
        "mean_latency_ms": sum(r["latency_ms"] for r in scored) / len(scored) if scored else None,
        "input_tokens": tokens_in,
        "output_tokens": tokens_out,
        "cost_usd_per_100_questions": cost,
    }


def paired_diff(records: list[dict]) -> dict:
    by_id: dict[str, dict[str, bool]] = {}
    for r in records:
        if not r["gold_error"]:
            by_id.setdefault(r["id"], {})[r["mode"]] = r["passed_lenient"]
    diffs = [float(m["semantic"]) - float(m["baseline"]) for m in by_id.values() if len(m) == 2]
    mean, lo, hi = bootstrap_ci(diffs)
    return {"n": len(diffs), "semantic_minus_baseline": mean, "ci95": [lo, hi]}


def block(records: list[dict], modes: list[str], model: str) -> dict:
    out = {m: summarize([r for r in records if r["mode"] == m], model) for m in modes}
    if len(modes) == 2:
        out["paired_diff"] = paired_diff(records)
    return out


def rescore(questions: list[dict], path) -> list[dict]:
    """Re-judge saved agent SQL (no API calls) for the given questions."""
    by_id = {q["id"]: q for q in questions}
    records = []
    for line in path.read_text().splitlines():
        r = json.loads(line)
        if (q := by_id.get(r["id"])) is None:
            continue
        rows, error = None, r["agent_error"]
        if r["sql"] and not error:
            try:
                _, rows = execute(r["sql"], None)
            except Exception as e:  # noqa: BLE001
                error = f"{type(e).__name__}: {e}"
        r["passed"], r["passed_lenient"], r["gold_error"] = judge(q, error, r["sql"], rows)
        r["reviewed"], r["split"] = q["reviewed"], q["split"]
        records.append(r)
    return records


def preflight() -> str | None:
    s = get_settings()
    if not s.anthropic_api_key:
        return "ANTHROPIC_API_KEY is not set (put it in .env). Nothing was run."
    try:
        execute("SELECT 1 AS ok", None)
    except Exception as e:  # noqa: BLE001
        return f"Cannot reach the warehouse ({type(e).__name__}: {e}). Start the stack with `make up`."
    return None


def git_sha() -> str:
    try:
        return subprocess.run(  # noqa: S603
            [shutil.which("git") or "git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            cwd=REPO_ROOT,
        ).stdout.strip()
    except Exception:  # noqa: BLE001
        return "unknown"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=["baseline", "semantic", "both"], default="both")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--reviewed-only", action="store_true")
    ap.add_argument("--tag")
    ap.add_argument("--split", choices=["dev", "test"])
    ap.add_argument("--rescore", action="store_true", help="re-judge saved answers, no API calls")
    args = ap.parse_args()

    questions = yaml.safe_load(QUESTIONS.read_text())
    if args.reviewed_only:
        questions = [q for q in questions if q["reviewed"]]
    if args.split:
        questions = [q for q in questions if q["split"] == args.split]
    if args.tag:
        questions = [q for q in questions if args.tag in q.get("tags", [])]
    questions = questions[: args.limit]
    if not questions:
        print("No questions match the filters.", file=sys.stderr)
        return 1
    model = get_settings().agent_model
    if args.rescore:
        records = rescore(questions, RESULTS / "agent_eval_questions.jsonl")
        modes = [m for m in ("baseline", "semantic") if any(r["mode"] == m for r in records)]
    else:
        if problem := preflight():
            print(problem, file=sys.stderr)
            return 1
        modes = ["baseline", "semantic"] if args.mode == "both" else [args.mode]
        records = [r for m in modes for r in run_mode(questions, m)]

    reviewed = [r for r in records if r["reviewed"]]
    numbers = {
        "model": model,
        "questions_run": len({r["id"] for r in records}),
        "rescored": args.rescore,
        "split": args.split or "all",
        "questions_reviewed": len({r["id"] for r in reviewed}),
        "gold_sql_errors": sorted({r["id"] for r in records if r["gold_error"]}),
        "headline_reviewed_only": block(reviewed, modes, model) if reviewed else None,
        "draft_all_rows": block(records, modes, model),
        "cost_note": None if PRICES.get(model) else f"price for {model} not confirmed; cost is null",
    }
    out = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": git_sha(),
        "baseline": BASELINE_DESC,
        "numbers": numbers,
    }
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "agent_eval.json").write_text(json.dumps(out, indent=2) + "\n")
    (RESULTS / "agent_eval_questions.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records))
    print(json.dumps(numbers, indent=2))
    if not reviewed:
        print("No reviewed rows yet: headline is null, all numbers above are draft.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Score the analytics agent on two question sets, two models and two prompt setups.

Sets:
  free_form  eval/questions.yaml (hand-written, gold SQL reviewed by Alessio), test split by default.
  generated  eval/generated_questions.yaml (scripts/gen_eval_questions.py), gold SQL from the semantic
             compiler. Alessio audits the wording of a random sample in eval/generated_audit.yaml.
Setups: baseline (schema-only prompt) and semantic (adds list_metrics and query_metric).

Writes results/agent_eval.json and results/agent_eval_questions.jsonl.
Needs ANTHROPIC_API_KEY and the SQL Server warehouse with all of 2024 loaded.
"""

import argparse
import json
import shutil
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import yaml

from fleet.agent import answer
from fleet.agent.scoring import bootstrap_ci, contains_result, has_order_by, same_result
from fleet.agent.tools import execute
from fleet.config import REPO_ROOT, get_settings

EVAL = REPO_ROOT / "eval"
RESULTS = REPO_ROOT / "results"
RECORDS = RESULTS / "agent_eval_questions.jsonl"
MODES = ["baseline", "semantic"]
MODES_DESC = {
    "baseline": "schema-only prompt: tools describe_table and run_sql, no semantic layer",
    "semantic": "baseline plus the semantic layer tools list_metrics and query_metric",
}
MODELS = ["claude-sonnet-5-5", "claude-haiku-5-5"]

# USD per million tokens (input, output), standard API pricing, no batch or caching discounts.
# Haiku 5.5 has a higher tier for prompts over 100k tokens; every agent call here is far below that.
PRICES: dict[str, tuple[float, float]] = {"claude-sonnet-5-5": (2.0, 10.0), "claude-haiku-5-5": (0.10, 0.50)}
PRICE_SOURCE = "https://platform.claude.com/docs/en/about-claude/pricing (read 2026-12-04)"

BIAS_NOTE = (
    "The generated set favors the semantic setup: every question maps to exactly one query_metric call, and "
    "metric definitions the wording leaves implicit (tip rate on card trips only, trip duration 1-180 min, "
    "revenue per mile on trips with distance > 0) are given to the semantic setup and not to the baseline. "
    "The free-form set has no such bias by construction, but is small."
)


def load_sets(split: str) -> dict[str, list[dict]]:
    free = [q for q in yaml.safe_load((EVAL / "questions.yaml").read_text()) if q["split"] == split]
    gen = yaml.safe_load((EVAL / "generated_questions.yaml").read_text())
    audit = {a["id"]: a for a in yaml.safe_load((EVAL / "generated_audit.yaml").read_text())}
    for q in gen:
        q["reviewed"] = bool(audit.get(q["id"], {}).get("reviewed"))
        q["audited"] = q["id"] in audit
    return {"free_form": free, "generated": gen}


def run_gold(q: dict) -> dict:
    """Run the gold SQL once. Returns {"rows": ...} or {"error": ...}."""
    if q["answer_type"] == "refuse":
        return {"rows": None}
    try:
        return {"rows": execute(q["gold_sql"], None)[1]}
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}


def judge(q: dict, gold: dict, error: str | None, sql: str, rows) -> tuple[bool, bool, str | None]:
    """Return (strict, lenient, gold_error).

    strict: same rows and columns as gold. lenient: gold's columns all present, extra columns allowed.
    Row order matters when the question sets `ordered`, else when the gold SQL has an ORDER BY.
    """
    if q["answer_type"] == "refuse":
        ok = error is None and not sql.strip()
        return ok, ok, None
    if "error" in gold:
        return False, False, gold["error"]
    if error or not sql:
        return False, False, None
    ordered = q["ordered"] if "ordered" in q else has_order_by(q["gold_sql"])
    return same_result(gold["rows"], rows, ordered), contains_result(gold["rows"], rows, ordered), None


def record(set_name: str, q: dict, model: str, mode: str, got, gold: dict) -> dict:
    passed, lenient, gold_error = judge(q, gold, got.error, got.sql, got.rows)
    return {
        "set": set_name,
        "id": q["id"],
        "model": model,
        "mode": mode,
        "reviewed": q["reviewed"],
        "shape": q.get("shape") or q.get("difficulty"),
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


def run_all(sets: dict[str, list[dict]], models: list[str], modes: list[str], workers: int) -> list[dict]:
    import anthropic

    client = anthropic.Anthropic(api_key=get_settings().anthropic_api_key, max_retries=10)
    golds = {(s, q["id"]): run_gold(q) for s, qs in sets.items() for q in qs}
    jobs = [(s, q, m, mode) for s, qs in sets.items() for q in qs for m in models for mode in modes]
    lock, done, records = threading.Lock(), [0], []
    RESULTS.mkdir(exist_ok=True)
    sink = RECORDS.open("w")  # streamed so a crash keeps finished rows (--rescore can read them)

    def work(job):
        s, q, m, mode = job
        rec = record(s, q, m, mode, answer(q["question"], mode, client=client, model=m), golds[(s, q["id"])])
        with lock:
            done[0] += 1
            records.append(rec)
            sink.write(json.dumps(rec) + "\n")
            sink.flush()
            status = "PASS" if rec["passed_lenient"] else "FAIL"
            print(f"[{done[0]}/{len(jobs)}] {s} {m} {mode} {q['id']} {status}", flush=True)

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(work, jobs))
    sink.close()
    return records


def rescore(sets: dict[str, list[dict]]) -> list[dict]:
    """Re-judge saved agent SQL (no API calls)."""
    qs = {(s, q["id"]): q for s, items in sets.items() for q in items}
    golds = {k: run_gold(q) for k, q in qs.items()}
    records = []
    for line in RECORDS.read_text().splitlines():
        r = json.loads(line)
        if (q := qs.get((r["set"], r["id"]))) is None:
            continue
        rows, error = None, r["agent_error"]
        if r["sql"] and not error:
            try:
                _, rows = execute(r["sql"], None)
            except Exception as e:  # noqa: BLE001
                error = f"{type(e).__name__}: {e}"
        r["passed"], r["passed_lenient"], r["gold_error"] = judge(
            q, golds[(r["set"], r["id"])], error, r["sql"], rows
        )
        r["reviewed"] = q["reviewed"]
        records.append(r)
    return records


def _ci(values: list[float]) -> dict:
    mean, lo, hi = bootstrap_ci(values)
    return {"mean": mean, "ci95": [lo, hi]}


def summarize(records: list[dict], model: str) -> dict:
    scored = [r for r in records if not r["gold_error"]]
    if not scored:
        return {"n": 0}
    acc = _ci([float(r["passed_lenient"]) for r in scored])
    tokens_in = sum(r["input_tokens"] for r in scored)
    tokens_out = sum(r["output_tokens"] for r in scored)
    p_in, p_out = PRICES[model]
    return {
        "n": len(scored),
        "passed": sum(r["passed_lenient"] for r in scored),
        "accuracy": acc["mean"],
        "ci95": acc["ci95"],
        "accuracy_strict": sum(r["passed"] for r in scored) / len(scored),
        "agent_errors": sum(bool(r["agent_error"]) for r in scored),
        "mean_latency_ms": sum(r["latency_ms"] for r in scored) / len(scored),
        "input_tokens_per_question": tokens_in / len(scored),
        "output_tokens_per_question": tokens_out / len(scored),
        "cost_usd_per_100_questions": (tokens_in * p_in + tokens_out * p_out) / 1e6 / len(scored) * 100,
    }


def paired(a: list[dict], b: list[dict], a_name: str, b_name: str) -> dict:
    """Mean of (b - a) per question with a bootstrap 95% CI. significant = CI excludes zero."""
    av = {r["id"]: r["passed_lenient"] for r in a if not r["gold_error"]}
    bv = {r["id"]: r["passed_lenient"] for r in b if not r["gold_error"]}
    ids = sorted(av.keys() & bv.keys())
    if not ids:
        return {"n": 0}
    d = _ci([float(bv[i]) - float(av[i]) for i in ids])
    lo, hi = d["ci95"]
    return {
        "n": len(ids),
        f"{b_name}_minus_{a_name}": d["mean"],
        "ci95": d["ci95"],
        f"only_{a_name}_right": sum(av[i] and not bv[i] for i in ids),
        f"only_{b_name}_right": sum(bv[i] and not av[i] for i in ids),
        "significant": bool(lo > 0 or hi < 0),
    }


def set_block(records: list[dict], models: list[str], modes: list[str]) -> dict:
    out: dict = {}
    for m in models:
        by_mode = {mode: [r for r in records if r["model"] == m and r["mode"] == mode] for mode in modes}
        block = {mode: summarize(rs, m) for mode, rs in by_mode.items() if rs}
        if all(by_mode.get(x) for x in MODES):
            block["paired_semantic_minus_baseline"] = paired(
                by_mode["baseline"], by_mode["semantic"], "baseline", "semantic"
            )
        out[m] = block
    if len(models) == 2:
        a, b = models
        out[f"paired_{b}_minus_{a}"] = {
            mode: paired(
                [r for r in records if r["model"] == a and r["mode"] == mode],
                [r for r in records if r["model"] == b and r["mode"] == mode],
                a,
                b,
            )
            for mode in modes
        }
    return out


def report(records: list[dict], sets: dict, models: list[str], modes: list[str]) -> dict:
    free = [r for r in records if r["set"] == "free_form"]
    gen = [r for r in records if r["set"] == "generated"]
    audited = [q for q in sets["generated"] if q["audited"]]
    shapes = sorted({q["shape"] for q in sets["generated"]})
    return {
        "free_form": {
            "what": "hand-written questions, gold SQL reviewed by Alessio; only reviewed rows are scored",
            "questions": len(sets["free_form"]),
            "gold_sql_errors": sorted({r["id"] for r in free if r["gold_error"]}),
            "results": set_block([r for r in free if r["reviewed"]], models, modes),
        },
        "generated": {
            "what": "questions generated from semantic/metrics.yaml; gold SQL from the semantic compiler",
            "questions": len(sets["generated"]),
            "audit": {
                "sampled": len(audited),
                "reviewed_ok": sum(q["reviewed"] for q in audited),
                "file": "eval/generated_audit.yaml",
            },
            "gold_sql_errors": sorted({r["id"] for r in gen if r["gold_error"]}),
            "results": set_block(gen, models, modes),
            "accuracy_by_shape": {
                s: {
                    f"{m} {mode}": summarize(
                        [r for r in gen if r["shape"] == s and r["model"] == m and r["mode"] == mode], m
                    ).get("accuracy")
                    for m in models
                    for mode in modes
                }
                for s in shapes
            },
        },
    }


def preflight() -> str | None:
    if not get_settings().anthropic_api_key:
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
    ap.add_argument("--models", nargs="+", default=MODELS, choices=list(PRICES))
    ap.add_argument("--modes", nargs="+", default=MODES, choices=MODES)
    ap.add_argument(
        "--sets", nargs="+", default=["free_form", "generated"], choices=["free_form", "generated"]
    )
    ap.add_argument("--split", choices=["dev", "test"], default="test", help="free-form split")
    ap.add_argument("--limit", type=int, help="first N questions per set (smoke runs)")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--rescore", action="store_true", help="re-judge saved answers, no API calls")
    args = ap.parse_args()

    sets = load_sets(args.split)
    sets = {s: qs[: args.limit] if s in args.sets else [] for s, qs in sets.items()}
    if args.rescore:
        records = rescore(sets)
        models = [m for m in args.models if any(r["model"] == m for r in records)]
    else:
        if problem := preflight():
            print(problem, file=sys.stderr)
            return 1
        models = args.models
        records = run_all(sets, models, args.modes, args.workers)
    records.sort(key=lambda r: (r["set"], r["id"], r["model"], r["mode"]))

    out = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": git_sha(),
        "rescored": args.rescore,
        "free_form_split": args.split,
        "models": models,
        "modes": MODES_DESC,
        "scoring": "pass = the agent's last query returns the gold rows (extra columns allowed); "
        "CIs are 10,000-resample bootstrap; paired diffs are per question",
        "workers": args.workers,
        "prices_usd_per_mtok": {m: PRICES[m] for m in models},
        "price_source": PRICE_SOURCE,
        "bias_note": BIAS_NOTE,
        "sets": report(records, sets, models, args.modes),
    }
    (RESULTS / "agent_eval.json").write_text(json.dumps(out, indent=2) + "\n")
    RECORDS.write_text("".join(json.dumps(r) + "\n" for r in records))
    print(json.dumps(out["sets"], indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

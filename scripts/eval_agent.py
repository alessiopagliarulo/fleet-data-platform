"""Score the analytics agent on two question sets, two models and three prompt setups.

Sets:
  free_form  eval/questions.yaml (hand-written, gold SQL reviewed by Alessio), test split by default.
  generated  eval/generated_questions.yaml (scripts/gen_eval_questions.py), gold SQL from the semantic
             compiler. Alessio audits the wording of a sample in eval/generated_audit.yaml.
Setups: baseline (schema-only prompt), baseline_defs (schema plus the metric definitions as text, the
ablation) and semantic (adds list_metrics and query_metric).

Writes results/agent_eval.json and results/agent_eval_questions.jsonl (smoke runs with --limit write
results/agent_eval_smoke.* instead). Needs ANTHROPIC_API_KEY and the warehouse with all of 2024 loaded.
"""

import argparse
import json
import random
import shutil
import statistics
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import anthropic
import yaml

from fleet.agent import answer
from fleet.agent.scoring import (
    contains_result,
    has_order_by,
    mcnemar_exact_p,
    paired_diff_ci,
    same_result,
    wilson_ci,
)
from fleet.agent.tools import execute
from fleet.config import REPO_ROOT, get_settings

EVAL = REPO_ROOT / "eval"
RESULTS = REPO_ROOT / "results"
MODES = ["baseline", "baseline_defs", "semantic"]
MODES_DESC = {
    "baseline": "schema-only prompt: tools describe_table and run_sql, no semantic layer",
    "baseline_defs": "baseline plus the metrics.yaml definitions pasted into the prompt (ablation)",
    "semantic": "baseline plus the semantic layer tools list_metrics and query_metric",
}
# (a, b): report b minus a. The first one is the primary comparison, fixed before the run.
COMPARISONS = [("baseline", "semantic"), ("baseline_defs", "semantic"), ("baseline", "baseline_defs")]
MODELS = ["claude-sonnet-5-5", "claude-haiku-5-5"]
PRIMARY = {
    "set": "free_form",
    "model": "claude-sonnet-5-5",
    "comparison": "semantic vs baseline",
    "rule": "win only if the 95% CI excludes 0 and McNemar p < 0.05, under lenient and strict scoring",
}

# USD per million tokens (input, output), standard API pricing, no batch or caching discounts.
# Haiku 5.5 has a higher tier for prompts over 100k tokens; every agent call here is far below that.
PRICES: dict[str, tuple[float, float]] = {"claude-sonnet-5-5": (2.0, 10.0), "claude-haiku-5-5": (0.10, 0.50)}
PRICE_SOURCE = "https://platform.claude.com/docs/en/about-claude/pricing (read 2026-12-04)"

BIAS_NOTE = (
    "Both sets score against the semantic layer's metric definitions. Some are implicit in the wording "
    "(tip rate on card trips only, trip duration 1-180 min, revenue per mile on trips with distance > 0), "
    "so the plain baseline cannot know them: 3 of the 29 free-form test questions and about a third of the "
    "generated ones depend on them. baseline_defs gets the same definitions as text, so semantic vs "
    "baseline_defs measures what the query_metric tool adds beyond knowing the definitions. The generated "
    "set also maps one-to-one onto query_metric requests, which favors the semantic setup, and its "
    "questions come from a few templates, so they are not independent: read it per metric and shape."
)
INFRA_ERRORS = {
    name
    for name in dir(anthropic)
    if isinstance(getattr(anthropic, name), type) and issubclass(getattr(anthropic, name), anthropic.APIError)
}
INFRA_ERRORS.add("APIConnectionError")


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


def is_infra_error(error: str | None) -> bool:
    """API or network failure (not the model's fault): excluded from scoring and counted separately."""
    return bool(error) and error.split(":", 1)[0] in INFRA_ERRORS


def metric_of(q: dict) -> str:
    return q["request"]["metric"] if "request" in q else (q.get("tags") or ["other"])[0]


def record(set_name: str, q: dict, model: str, mode: str, got, gold: dict) -> dict:
    passed, lenient, gold_error = judge(q, gold, got.error, got.sql, got.rows)
    return {
        "set": set_name,
        "id": q["id"],
        "model": model,
        "mode": mode,
        "reviewed": q["reviewed"],
        "shape": q.get("shape") or q.get("difficulty"),
        "metric": metric_of(q),
        "passed": passed,
        "passed_lenient": lenient,
        "gold_error": gold_error,
        "infra_error": is_infra_error(got.error),
        "latency_ms": got.latency_ms,
        "input_tokens": got.input_tokens,
        "output_tokens": got.output_tokens,
        "agent_error": got.error,
        "answer": got.answer,
        "sql": got.sql,
    }


def run_all(sets, models, modes, workers: int, sink_path) -> list[dict]:
    client = anthropic.Anthropic(api_key=get_settings().anthropic_api_key, max_retries=10)
    golds = {(s, q["id"]): run_gold(q) for s, qs in sets.items() for q in qs}
    jobs = [(s, q, m, mode) for s, qs in sets.items() for q in qs for m in models for mode in modes]
    random.Random(7).shuffle(jobs)  # noqa: S311 - spread load so no model or setup runs in a quieter window
    lock, done, records = threading.Lock(), [0], []
    sink = sink_path.open("w")  # streamed so a crash keeps finished rows

    def work(job):
        s, q, m, mode = job
        rec = record(s, q, m, mode, answer(q["question"], mode, client=client, model=m), golds[(s, q["id"])])
        with lock:
            done[0] += 1
            records.append(rec)
            sink.write(json.dumps(rec) + "\n")
            sink.flush()
            status = "INFRA" if rec["infra_error"] else "PASS" if rec["passed_lenient"] else "FAIL"
            print(f"[{done[0]}/{len(jobs)}] {s} {m} {mode} {q['id']} {status}", flush=True)
        return rec

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(work, jobs))
    # One sequential retry for API/network failures, so they do not count as wrong answers.
    retry = {(r["set"], r["id"], r["model"], r["mode"]) for r in records if r["infra_error"]}
    if retry:
        records[:] = [r for r in records if (r["set"], r["id"], r["model"], r["mode"]) not in retry]
        by_key = {(s, q["id"]): q for s, qs in sets.items() for q in qs}
        for s, i, m, mode in sorted(retry):
            work((s, by_key[(s, i)], m, mode))  # appends to records
    sink.close()
    return records


def rescore(sets, path) -> tuple[list[dict], list[dict]]:
    """Re-judge saved agent SQL (no API calls). Returns (rescored, rows outside the filters, untouched)."""
    qs = {(s, q["id"]): q for s, items in sets.items() for q in items}
    golds = {k: run_gold(q) for k, q in qs.items()}
    records, kept = [], []
    for line in path.read_text().splitlines():
        r = json.loads(line)
        if (q := qs.get((r["set"], r["id"]))) is None:
            kept.append(r)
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
        r["reviewed"], r["metric"] = q["reviewed"], metric_of(q)
        r["infra_error"] = is_infra_error(r["agent_error"])
        records.append(r)
    return records, kept


def scored(records: list[dict]) -> list[dict]:
    return [r for r in records if not r["gold_error"] and not r.get("infra_error")]


def summarize(records: list[dict], model: str) -> dict:
    rs = scored(records)
    if not rs:
        return {"n": 0}
    n, passed, strict = len(rs), sum(r["passed_lenient"] for r in rs), sum(r["passed"] for r in rs)
    lat = sorted(r["latency_ms"] for r in rs)
    tokens_in = sum(r["input_tokens"] for r in rs)
    tokens_out = sum(r["output_tokens"] for r in rs)
    p_in, p_out = PRICES[model]
    return {
        "n": n,
        "passed": passed,
        "accuracy": passed / n,
        "ci95": list(wilson_ci(passed, n)),
        "passed_strict": strict,
        "accuracy_strict": strict / n,
        "ci95_strict": list(wilson_ci(strict, n)),
        "infra_errors_excluded": sum(bool(r.get("infra_error")) for r in records),
        "median_latency_ms": statistics.median(lat),
        "p90_latency_ms": lat[min(len(lat) - 1, int(0.9 * len(lat)))],
        "mean_latency_ms": sum(lat) / n,
        "input_tokens_per_question": tokens_in / n,
        "output_tokens_per_question": tokens_out / n,
        "cost_usd_per_100_questions": (tokens_in * p_in + tokens_out * p_out) / 1e6 / n * 100,
    }


def paired(a: list[dict], b: list[dict], a_name: str, b_name: str) -> dict:
    """b minus a on the questions both scored, under lenient and strict scoring.

    CI: Newcombe hybrid score interval for paired proportions. Test: exact McNemar.
    significant: CI excludes zero and p < 0.05, under both scorings.
    """
    out: dict = {}
    for key, field in (("lenient", "passed_lenient"), ("strict", "passed")):
        av, bv = {r["id"]: r[field] for r in scored(a)}, {r["id"]: r[field] for r in scored(b)}
        ids = sorted(av.keys() & bv.keys())
        both = sum(av[i] and bv[i] for i in ids)
        only_a = sum(av[i] and not bv[i] for i in ids)
        only_b = sum(bv[i] and not av[i] for i in ids)
        d, lo, hi = paired_diff_ci(both, only_a, only_b, len(ids) - both - only_a - only_b)
        p = mcnemar_exact_p(only_a, only_b)
        out[key] = {
            "n": len(ids),
            f"{b_name}_minus_{a_name}": d,
            "ci95": [lo, hi],
            f"only_{a_name}_right": only_a,
            f"only_{b_name}_right": only_b,
            "mcnemar_p": p,
            "significant": bool(ids) and (lo > 0 or hi < 0) and p < 0.05,
        }
    out["significant"] = out["lenient"]["significant"] and out["strict"]["significant"]
    return out


def set_block(records: list[dict], models: list[str], modes: list[str]) -> dict:
    out: dict = {}
    for m in models:
        by_mode = {mode: [r for r in records if r["model"] == m and r["mode"] == mode] for mode in modes}
        block = {mode: summarize(rs, m) for mode, rs in by_mode.items() if rs}
        for a, b in COMPARISONS:
            if by_mode.get(a) and by_mode.get(b):
                block[f"{b}_vs_{a}"] = paired(by_mode[a], by_mode[b], a, b)
        out[m] = block
    if len(models) == 2:
        a, b = models
        out[f"{b}_vs_{a}"] = {
            mode: paired(
                [r for r in records if r["model"] == a and r["mode"] == mode],
                [r for r in records if r["model"] == b and r["mode"] == mode],
                a,
                b,
            )
            for mode in modes
        }
    return out


def breakdown(records: list[dict], key: str, models: list[str], modes: list[str]) -> dict:
    """Lenient accuracy per value of `key` (metric or shape), as 'passed/n' per model and setup."""
    out: dict = {}
    for v in sorted({r[key] for r in records}):
        row = {}
        for m in models:
            for mode in modes:
                rs = scored([r for r in records if r[key] == v and r["model"] == m and r["mode"] == mode])
                if rs:
                    row[f"{m} {mode}"] = f"{sum(r['passed_lenient'] for r in rs)}/{len(rs)}"
        out[v] = row
    return out


def report(records: list[dict], sets: dict, models: list[str], modes: list[str]) -> dict:
    free = [r for r in records if r["set"] == "free_form"]
    gen = [r for r in records if r["set"] == "generated"]
    audited = [q for q in sets["generated"] if q["audited"]]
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
            "by_metric": breakdown(gen, "metric", models, modes),
            "by_shape": breakdown(gen, "shape", models, modes),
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
    ap.add_argument("--limit", type=int, help="first N questions per set; writes agent_eval_smoke.*")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--rescore", action="store_true", help="re-judge saved answers, no API calls")
    args = ap.parse_args()

    stem = "agent_eval_smoke" if args.limit else "agent_eval"
    summary_path, records_path = RESULTS / f"{stem}.json", RESULTS / f"{stem}_questions.jsonl"
    sets = load_sets(args.split)
    sets = {s: qs[: args.limit] if s in args.sets else [] for s, qs in sets.items()}
    RESULTS.mkdir(exist_ok=True)
    kept: list[dict] = []
    if args.rescore:
        records, kept = rescore(sets, records_path)
        models = [m for m in args.models if any(r["model"] == m for r in records)]
        modes = [m for m in args.modes if any(r["mode"] == m for r in records)]
    else:
        if problem := preflight():
            print(problem, file=sys.stderr)
            return 1
        models, modes = args.models, args.modes
        records = run_all(sets, models, modes, args.workers, records_path)
    records.sort(key=lambda r: (r["set"], r["id"], r["model"], r["mode"]))

    out = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": git_sha(),
        "rescored": args.rescore,
        "free_form_split": args.split,
        "models": models,
        "modes": {m: MODES_DESC[m] for m in modes},
        "primary_comparison": PRIMARY,
        "scoring": (
            "lenient: the agent's last query returns the gold rows, extra columns allowed; strict: exact "
            "columns too. Accuracy CI: Wilson. Paired differences: Newcombe hybrid score CI and exact "
            "McNemar test on the same questions. API/network failures are retried once, then excluded "
            "and counted. Default sampling (the SDK rejects temperature), one run per question."
        ),
        "latency_note": f"{args.workers} concurrent workers share the warehouse and the API rate limit; "
        "latency includes SDK retry waits, so read it as relative between setups, not as single-user latency",
        "prices_usd_per_mtok": {m: PRICES[m] for m in models},
        "price_source": PRICE_SOURCE,
        "bias_note": BIAS_NOTE,
        "sets": report(records, sets, models, modes),
    }
    summary_path.write_text(json.dumps(out, indent=2) + "\n")
    records_path.write_text("".join(json.dumps(r) + "\n" for r in [*records, *kept]))
    print(json.dumps(out["sets"], indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

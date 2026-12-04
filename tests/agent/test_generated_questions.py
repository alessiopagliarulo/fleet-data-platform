import importlib.util
import random
from pathlib import Path

import pytest
import yaml

from fleet.agent.guard import check_sql
from fleet.agent.question_gen import SEED, SHAPES, candidates, describe, rendered_gold
from fleet.agent.tools import render_sql
from fleet.contracts import MetricRequest
from fleet.semantic import compile_request, load_model

ROOT = Path(__file__).parents[2]
GENERATED = yaml.safe_load((ROOT / "eval" / "generated_questions.yaml").read_text())
AUDIT = yaml.safe_load((ROOT / "eval" / "generated_audit.yaml").read_text())


def _load_eval_script():
    spec = importlib.util.spec_from_file_location("eval_agent", ROOT / "scripts" / "eval_agent.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_generated_set_shape():
    assert len(GENERATED) == sum(SHAPES.values()) == 150
    assert len({q["id"] for q in GENERATED}) == 150
    assert len({q["question"] for q in GENERATED}) == 150
    assert {q["shape"] for q in GENERATED} == set(SHAPES)
    assert "cancellation_rate" not in {q["request"]["metric"] for q in GENERATED}


@pytest.mark.parametrize("q", GENERATED, ids=lambda q: q["id"])
def test_gold_is_the_compiler_output_for_its_request(q):
    """The whole claim of the generated set: gold SQL == compile_request(request), nothing hand-edited."""
    req = MetricRequest(**q["request"])
    assert q["gold_sql"].strip() == render_sql(*compile_request(load_model(), req)).strip()
    check_sql(q["gold_sql"])
    assert q["ordered"] == (req.order is not None)
    if any(d.endswith("_borough") for d in req.group_by):
        assert "EWR, N/A and Unknown" in q["question"]
    assert " between " not in q["question"] or "inclusive" in q["question"]  # no clock-hour "between"


def test_audit_is_a_sample_of_the_generated_set():
    ids = {q["id"] for q in GENERATED}
    assert len(AUDIT) == 20
    assert {a["id"] for a in AUDIT} <= ids
    assert all(isinstance(a["reviewed"], bool) for a in AUDIT)  # only Alessio flips this to true
    by_id = {q["id"]: q for q in GENERATED}
    for a in AUDIT:
        assert a["question"] == by_id[a["id"]]["question"]
        assert a["means"] == describe(MetricRequest(**by_id[a["id"]]["request"]))


def test_generation_is_deterministic():
    def first(shape):
        return [g.question for g, _ in zip(candidates(random.Random(SEED), shape), range(5), strict=False)]

    for shape in SHAPES:
        assert first(shape) == first(shape)


def test_topn_requests_are_ranked_and_capped():
    stream = candidates(random.Random(1), "topn")
    for _ in range(30):
        g = next(stream)
        assert g.ordered and g.request.order and g.request.limit <= 10
        assert f"TOP ({g.request.limit})" in rendered_gold(g)


def test_judge_uses_the_question_ordered_flag():
    ev = _load_eval_script()
    gold = {"rows": [["Queens", 2.0], ["Bronx", 1.0]]}
    q = {"answer_type": "table", "gold_sql": "SELECT a FROM t ORDER BY a", "ordered": False}
    assert ev.judge(q, gold, None, "SELECT 1", [["Bronx", 1.0], ["Queens", 2.0]])[1]
    q["ordered"] = True
    assert not ev.judge(q, gold, None, "SELECT 1", [["Bronx", 1.0], ["Queens", 2.0]])[1]
    assert ev.judge(q, {"error": "boom"}, None, "SELECT 1", [])[2] == "boom"


def test_paired_counts_and_significance():
    ev = _load_eval_script()

    def recs(passes):
        return [
            {"id": str(i), "passed_lenient": p, "passed": p, "gold_error": None, "infra_error": False}
            for i, p in enumerate(passes)
        ]

    out = ev.paired(recs([False] * 30), recs([True] * 30), "baseline", "semantic")
    assert out["lenient"]["semantic_minus_baseline"] == 1.0 and out["significant"]
    assert out["lenient"]["only_semantic_right"] == 30 and out["lenient"]["only_baseline_right"] == 0
    # 4-0 on 29 questions: the old percentile bootstrap called this significant; McNemar p = 0.125 does not
    four_nil = ev.paired(recs([True] * 25 + [False] * 4), recs([True] * 29), "baseline", "semantic")
    assert not four_nil["significant"] and four_nil["lenient"]["mcnemar_p"] == 0.125
    tie = ev.paired(recs([True, False] * 10), recs([False, True] * 10), "baseline", "semantic")
    assert tie["lenient"]["semantic_minus_baseline"] == 0.0 and not tie["significant"]


def test_infra_errors_are_not_wrong_answers():
    ev = _load_eval_script()
    assert ev.is_infra_error("RateLimitError: 429")
    assert ev.is_infra_error("APIConnectionError: Connection error.")
    assert not ev.is_infra_error("ValueError: unknown metric")
    assert not ev.is_infra_error(None)

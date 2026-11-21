from pathlib import Path

import pytest
import yaml

from fleet.agent.guard import check_sql
from fleet.agent.scoring import has_order_by

QUESTIONS = yaml.safe_load((Path(__file__).parents[2] / "eval" / "questions.yaml").read_text())
ANSWERABLE = [q for q in QUESTIONS if q["answer_type"] != "refuse"]


def test_shape():
    assert len(QUESTIONS) == 60
    assert len({q["id"] for q in QUESTIONS}) == 60
    assert sum(q["answer_type"] == "refuse" for q in QUESTIONS) == 5
    assert all(q["reviewed"] is False for q in QUESTIONS)  # only Alessio flips this
    assert {q["difficulty"] for q in QUESTIONS} <= {"easy", "medium", "hard"}
    assert {q["answer_type"] for q in QUESTIONS} <= {"scalar", "table", "refuse"}


@pytest.mark.parametrize("q", ANSWERABLE, ids=lambda q: q["id"])
def test_gold_sql_passes_guard(q):
    check_sql(q["gold_sql"])
    has_order_by(q["gold_sql"])


def test_refuse_rows_have_no_gold_sql():
    assert all(not q["gold_sql"] for q in QUESTIONS if q["answer_type"] == "refuse")

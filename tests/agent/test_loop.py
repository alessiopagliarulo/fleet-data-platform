from types import SimpleNamespace

from fleet.agent import answer
from fleet.agent.tools import Toolbox


def use(name, tool_id, **inp):
    return SimpleNamespace(type="tool_use", id=tool_id, name=name, input=inp)


def reply(*blocks):
    return SimpleNamespace(content=list(blocks), usage=SimpleNamespace(input_tokens=100, output_tokens=10))


class FakeClient:
    """Plays back scripted replies and records each request."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.requests = []
        self.messages = self

    def create(self, **kwargs):
        self.requests.append({**kwargs, "messages": list(kwargs["messages"])})
        return self.replies.pop(0)


def fake_executor(sql, params):
    if "boom" in sql:
        raise RuntimeError("db exploded")
    return ["n"], [[42]]


JAN_REQUEST = {"metric": "completed_trips", "start": "2024-01-01", "end": "2024-01-31"}


def test_tool_call_then_submit():
    client = FakeClient(
        [
            reply(use("query_metric", "t1", **JAN_REQUEST)),
            reply(use("submit_answer", "t2", answer="There were 42 trips.", sql="")),
        ]
    )
    a = answer("How many trips in January?", "semantic", client=client, executor=fake_executor)
    assert a.error is None and a.answer == "There were 42 trips."
    assert a.columns == ["n"] and a.rows == [[42]]
    assert a.request is not None and a.request.metric == "completed_trips"
    assert "20240101" in a.sql and "%(" not in a.sql
    assert (a.input_tokens, a.output_tokens) == (200, 20)
    assert a.latency_ms >= 0 and a.model == "claude-sonnet-5-5"
    first = client.requests[0]
    assert "temperature" not in first and first["model"] == "claude-sonnet-5-5"
    assert {t["name"] for t in first["tools"]} == {
        "list_metrics",
        "describe_table",
        "query_metric",
        "run_sql",
        "submit_answer",
    }
    # the tool result went back to the model
    last_user = client.requests[1]["messages"][-1]
    assert last_user["content"][0]["tool_use_id"] == "t1"


def test_tool_error_is_returned_to_model_and_it_recovers():
    client = FakeClient(
        [
            reply(use("run_sql", "t1", sql="DROP TABLE dw.fact_trip")),
            reply(use("run_sql", "t2", sql="SELECT COUNT(*) AS n FROM dw.fact_trip")),
            reply(use("submit_answer", "t3", answer="42 trips.", sql="SELECT COUNT(*) FROM dw.fact_trip")),
        ]
    )
    a = answer("count trips", "baseline", client=client, executor=fake_executor)
    assert a.error is None and a.rows == [[42]] and a.request is None
    err = client.requests[1]["messages"][-1]["content"][0]
    assert err["is_error"] is True and "only a SELECT" in err["content"]


def test_executor_failure_is_a_tool_error_not_a_crash():
    client = FakeClient(
        [
            reply(use("run_sql", "t1", sql="SELECT 'boom' AS x FROM dw.fact_trip")),
            reply(use("submit_answer", "t2", answer="I could not run the query.", sql="")),
        ]
    )
    a = answer("q", "baseline", client=client, executor=fake_executor)
    assert a.error is None and "db exploded" in client.requests[1]["messages"][-1]["content"][0]["content"]
    assert a.rows == [] and a.sql == ""


def test_baseline_has_no_semantic_tools():
    client = FakeClient(
        [
            reply(use("query_metric", "t1", **JAN_REQUEST)),
            reply(use("submit_answer", "t2", answer="x", sql="")),
        ]
    )
    answer("q", "baseline", client=client, executor=fake_executor)
    assert {t["name"] for t in client.requests[0]["tools"]} == {"describe_table", "run_sql", "submit_answer"}
    assert "unknown tool" in client.requests[1]["messages"][-1]["content"][0]["content"]


def test_max_turn_cutoff_forces_submit_answer():
    looping = [reply(use("list_metrics", f"t{i}")) for i in range(6)]
    client = FakeClient([*looping, reply(use("submit_answer", "final", answer="gave up", sql=""))])
    a = answer("q", "semantic", client=client, executor=fake_executor)
    assert a.error is None and a.answer == "gave up"
    assert len(client.requests) == 7
    assert client.requests[-1]["tool_choice"] == {"type": "tool", "name": "submit_answer"}
    assert all(r["tool_choice"] == {"type": "auto"} for r in client.requests[:-1])


def test_plain_text_reply_is_nudged_to_submit():
    client = FakeClient(
        [
            reply(SimpleNamespace(type="text", text="Sure, thinking...")),
            reply(use("submit_answer", "t1", answer="done", sql="")),
        ]
    )
    a = answer("q", "semantic", client=client, executor=fake_executor)
    assert a.answer == "done"
    assert client.requests[1]["messages"][-1]["role"] == "user"


def test_submit_in_same_turn_as_query_is_rejected_then_resubmitted():
    client = FakeClient(
        [
            reply(
                use("run_sql", "t1", sql="SELECT 1 AS n FROM dw.dim_date"),
                use("submit_answer", "t2", answer="guess", sql=""),
            ),
            reply(use("submit_answer", "t3", answer="real answer", sql="")),
        ]
    )
    a = answer("q", "baseline", client=client, executor=fake_executor)
    assert a.answer == "real answer" and a.rows == [[42]]


def test_never_raises():
    class Broken:
        messages = SimpleNamespace(create=lambda **kw: (_ for _ in ()).throw(ConnectionError("down")))

    a = answer("q", "semantic", client=Broken(), executor=fake_executor)
    assert a.error and "down" in a.error and a.answer == ""
    assert answer("q", "bogus", client=Broken()).error


def test_missing_api_key_is_an_error_field(monkeypatch):
    from fleet.config import get_settings

    monkeypatch.setattr(get_settings(), "anthropic_api_key", "")
    a = answer("q", "semantic")
    assert a.error and "ANTHROPIC_API_KEY" in a.error


def test_toolbox_describe_and_list():
    tb = Toolbox("semantic", fake_executor)
    assert "total_revenue" in {m["name"] for m in tb.call("list_metrics", {})["metrics"]}
    assert "trip_status" in tb.call("describe_table", {"name": "dw.fact_trip"})["description"]
    assert "error" in tb.call("describe_table", {"name": "staging.yellow_trips"})
    assert "error" in tb.call("query_metric", {"metric": "nope", "start": "2024-01-01", "end": "2024-01-31"})

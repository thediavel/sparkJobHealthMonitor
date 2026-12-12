"""Runs the LangGraph agent end to end against a mocked Anthropic Messages API."""

import json

import anthropic
import httpx2

from sparkhealth.graph import build_graph, default_model, review_run


def _msg(content, stop_reason):
    return {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
            "content": content, "stop_reason": stop_reason, "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 10}}


def mocked_claude(responses, requests):
    """A real ChatAnthropic whose HTTP calls are answered by ``responses`` in order."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        requests.append(json.loads(request.content))
        return httpx2.Response(200, json=responses[len(requests) - 1])

    llm = default_model()
    llm.__dict__["_client"] = anthropic.Anthropic(
        api_key="test", http_client=anthropic.DefaultHttpxClient(transport=httpx2.MockTransport(handler)))
    return llm


def test_agent_drills_into_stage_and_reports(store, rules):
    requests = []
    llm = mocked_claude([
        _msg([{"type": "tool_use", "id": "tu_1", "name": "get_top_stages",
               "input": {"sort_by": "skew_ratio", "limit": 2}}], "tool_use"),
        _msg([{"type": "tool_use", "id": "tu_2", "name": "get_stage_details", "input": {"stage_id": 2}},
              {"type": "tool_use", "id": "tu_3", "name": "check_rules_on_run",
               "input": {"other_app_id": "application_1765000000000_0003"}}], "tool_use"),
        _msg([{"type": "text", "text": "## Verdict\nSkewed join."}], "end_turn"),
    ], requests)

    report, mode, analysis = review_run(store, "application_1765000000000_0004", rules, llm=llm)

    assert mode == "agent" and report.startswith("## Verdict")
    assert analysis.health == "CRITICAL"
    first = requests[0]
    assert first["model"] == "claude-opus-5-5"
    assert first["thinking"] == {"type": "adaptive"}
    assert first["output_config"]["effort"] == "high"
    assert {t["name"] for t in first["tools"]} >= {"get_top_stages", "get_stage_details", "check_rules_on_run"}
    assert "spark.sql.shuffle.partitions" in json.dumps(first["messages"])

    def tool_results(req):
        return {b["tool_use_id"]: b["content"] for b in req["messages"][-1]["content"] if b["type"] == "tool_result"}

    def text(c):
        return c if isinstance(c, str) else "".join(b.get("text", "") for b in c)

    top = json.loads(text(tool_results(requests[1])["tu_1"]))
    assert top[0]["name"].startswith("join") and len(top) == 2
    second = tool_results(requests[2])
    assert json.loads(text(second["tu_2"]))[0]["stage_id"] == 2
    assert json.loads(text(second["tu_3"])) == []  # run 3 was healthy: the issue is new


def test_refusal_falls_back_to_rule_report(store, rules):
    llm = mocked_claude([_msg([], "refusal")], [])
    report, mode, _ = review_run(store, "application_1765000000000_0004", rules, llm=llm)
    assert mode == "rules" and report.startswith("# Spark run health")


def test_no_llm_path_never_calls_model(store, rules):
    report, mode, analysis = review_run(store, "application_1765000000000_0004", rules, use_llm=False)
    assert mode == "rules" and "CRITICAL" in report


def test_graph_shape(store, rules):
    g = build_graph(store, "application_1765000000000_0004", rules).get_graph()
    assert {"analyze", "agent", "tools", "finalize", "rule_report"} <= set(g.nodes)

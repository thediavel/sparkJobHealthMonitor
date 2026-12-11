"""Runs the agent loop end to end against a mocked Messages API."""

import json

import anthropic
import httpx2

from sparkhealth.agent import run_agent
from sparkhealth.analysis import analyze_run


def _msg(content, stop_reason):
    return {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
            "content": content, "stop_reason": stop_reason, "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 10}}


def test_agent_calls_tools_and_returns_report(store, rules):
    requests = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return httpx2.Response(200, json=_msg([
                {"type": "tool_use", "id": "tu_1", "name": "get_top_stages",
                 "input": {"sort_by": "skew_ratio", "limit": 2}},
            ], "tool_use"))
        return httpx2.Response(200, json=_msg([{"type": "text", "text": "## Verdict\nSkewed join."}], "end_turn"))

    client = anthropic.Anthropic(api_key="test", http_client=anthropic.DefaultHttpxClient(
        transport=httpx2.MockTransport(handler)))
    analysis = analyze_run(store, "application_1765000000000_0004", rules)
    report = run_agent(store, analysis, client=client)

    assert report.startswith("## Verdict")
    first = requests[0]
    assert first["model"] == "claude-opus-5-5"
    assert first["thinking"] == {"type": "adaptive"}
    assert {t["name"] for t in first["tools"]} >= {"get_top_stages", "get_run_history", "get_spark_config"}
    assert "spark.sql.shuffle.partitions" in first["messages"][0]["content"]
    tool_result = requests[1]["messages"][-1]["content"][0]
    assert tool_result["type"] == "tool_result"
    stages = json.loads(tool_result["content"] if isinstance(tool_result["content"], str)
                        else tool_result["content"][0]["text"])
    assert stages[0]["name"].startswith("join") and len(stages) == 2

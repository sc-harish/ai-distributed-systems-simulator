import json

import anthropic
import httpx
import pytest
from fastapi.testclient import TestClient

from simulator import brain, server
from simulator.engine import run_headless
from simulator.graph import simulate
from simulator.models import normalise
from simulator.parsing import parse

TEXT = "Simulate what happens when Kafka becomes unavailable while my payment service is processing transactions."


def last(events, type_):
    return [e for e in events if e["type"] == type_][-1]


def test_graph_matches_headless_engine():
    events = list(simulate(TEXT))
    metrics, frames, _ = run_headless(normalise(parse(TEXT)))
    assert last(events, "report")["metrics"] == metrics
    assert [e["frame"] for e in events if e["type"] == "frame"] == frames
    assert len(last(events, "report")["report"]["findings"]) == 7


def fake_brain(answer, status=200):
    """A real Brain whose HTTP traffic is answered locally, so the request shape is exercised too."""
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append((request, body))
        if status != 200:
            return httpx.Response(status, json={"type": "error", "error": {"type": "authentication_error", "message": "no"}})
        return httpx.Response(200, json=dict(
            id="msg_1", type="message", role="assistant", model=body["model"], stop_reason="end_turn", stop_sequence=None,
            content=[dict(type="text", text=json.dumps(answer(body)))], usage=dict(input_tokens=1, output_tokens=1)))

    b = brain.Brain()
    b.client = anthropic.Anthropic(api_key="test", max_retries=0,
                                   http_client=anthropic.DefaultHttpxClient(transport=httpx.MockTransport(handler)))
    return b, seen


@pytest.fixture(autouse=True)
def no_credentials(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")


def answer(body):
    if "architect agent" in body["system"]:
        return dict(title="Kafka down", nodes=[dict(id="pay", name="Pay", kind="service", assumed=False),
                                               dict(id="kafka", name="Kafka", kind="broker", assumed=False),
                                               dict(id="led", name="Ledger", kind="service", assumed=True)],
                    edges=[dict(source="pay", target="led", kind="event", via="kafka")],
                    patterns=dict(idempotency=False, outbox=False, dlq=False, circuit_breaker=False, max_retries=2),
                    faults=[dict(type="outage", target="kafka", start=8, duration=16)], notes=[])
    if "one service" in body["system"]:
        return dict(strategy="backoff", reason="Kafka needs room to recover.")
    return dict(verdict="V", story="S", findings=[dict(concept="Idempotency", explanation="E")], recommendations=["R"])


def test_claude_agents_drive_the_run():
    b, seen = fake_brain(answer)
    events = list(simulate(TEXT, brain=b))
    assert last(events, "spec")["author"] == "claude"
    decisions = [x for e in events if e["type"] == "frame" for x in e["events"] if x["kind"] == "decision"]
    assert decisions and decisions[0]["author"] == "claude" and decisions[0]["strategy"] == "backoff"
    report = last(events, "report")["report"]
    assert report["author"] == "claude" and report["verdict"] == "V" and len(report["findings"]) == 7
    request, body = seen[0]
    assert "server-side-fallback" in request.headers["anthropic-beta"] and body["fallbacks"] == "default"
    assert body["output_config"]["effort"] == "low" and body["output_config"]["format"]["type"] == "json_schema"


def test_claude_failure_falls_back_to_rules_after_one_call():
    b, seen = fake_brain(answer, status=401)
    events = list(simulate(TEXT, brain=b))
    assert len(seen) == 1 and any(e["type"] == "notice" for e in events)
    assert last(events, "report")["report"]["author"] == "rules"


def test_http_stream_and_errors(monkeypatch):
    monkeypatch.setenv("SIMULATOR_LLM", "off")
    client = TestClient(server.app)
    read = lambda body: [json.loads(x[6:]) for x in client.post("/api/simulate", json=body).text.split("\n\n") if x]
    first = read(dict(description=TEXT))
    assert first[0]["type"] == "spec" and first[-1]["type"] == "report"
    spec = first[0]["spec"]
    spec["patterns"].update(idempotency=True, outbox=True)
    assert read(dict(spec=spec))[-1]["metrics"]["duplicate_effects"] == 0
    assert read(dict(description="hello world"))[-1]["type"] == "error"


def test_advice_never_drops_a_pattern_the_failure_did_not_exercise():
    text = ("Booking service writes to Postgres and publishes to Kafka, consumed by billing service. Postgres goes down. "
            "We have a circuit breaker, idempotency and an outbox.")
    advice = last(list(simulate(text)), "report")["report"]["recommendations"][0]
    assert "circuit breaker" in advice and "outbox" not in advice


def test_advice_for_the_headline_example():
    advice = last(list(simulate(TEXT)), "report")["report"]["recommendations"][0]
    assert advice.startswith("Add idempotency and the transactional outbox. ") and "0 duplicates, 0 missing updates" in advice

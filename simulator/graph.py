"""The LangGraph application.

    architect -> coordinator -> (client | service | broker | resource agents, in parallel) -> coordinator -> ...
                      \\-> explorer (what-if runs) -> analyst -> END

One coordinator <-> agents round trip is one simulated second. The coordinator owns the clock, the faults and the
network. Each agent receives only its own state and inbox through Send, so agents interact by messages alone.
"""
import json
from collections import Counter
from typing import Any, Dict, Iterator, List, Optional

from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from typing_extensions import Annotated, TypedDict

from . import engine
from .brain import Brain, BrainError
from .models import Spec, normalise
from .parsing import parse
from .report import CONCEPTS, what_if, write_report

AGENT_FOR = {"client": "client_agent", "service": "service_agent", "broker": "broker_agent",
             "database": "resource_agent", "cache": "resource_agent", "external": "resource_agent"}


def by_node(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    """Merge results of agents that ran in parallel."""
    return {**old, **new}


class SimState(TypedDict, total=False):
    description: str
    spec: Optional[Spec]
    topo: engine.Topology
    tick: int
    done: bool
    agents: Annotated[Dict[str, Any], by_node]  # node id -> {state, out, events}
    inbox: Dict[str, List[dict]]
    transit: List[dict]
    lost: int  # messages the network dropped this tick
    frames: List[dict]
    counts: Dict[str, int]
    decisions: List[dict]
    metrics: dict
    rows: List[dict]


class AgentInput(TypedDict):
    topo: engine.Topology
    node: str
    state: dict
    inbox: List[dict]
    tick: int


def brain_of(config: RunnableConfig) -> Optional[Brain]:
    return config["configurable"].get("brain")


def architect(state: SimState, config: RunnableConfig) -> dict:
    emit, brain, spec, author = get_stream_writer(), brain_of(config), state.get("spec"), "you"
    if spec is None:
        author = "rules"
        if brain:
            emit(dict(type="status", text="Architect is reading your description"))
            try:
                spec, author = normalise(brain.design(state["description"])), "claude"
            except (BrainError, ValueError) as e:
                emit(dict(type="notice", text=f"{e}. Using the built-in parser instead."))
        spec = spec or parse(state["description"])
    if author != "claude":
        spec = normalise(spec)
    topo = engine.Topology(spec)
    emit(dict(type="spec", spec=spec.model_dump(), author=author))
    fresh = {n: dict(state=engine.new_state(k.kind), out=[], events=[]) for n, k in topo.nodes.items()}
    return dict(spec=spec, topo=topo, agents=fresh, tick=0, done=False, transit=[], frames=[], counts={}, decisions=[])


def coordinator(state: SimState) -> dict:
    """Collect what every agent did, publish the frame, then advance the clock and deliver messages."""
    emit, topo, tick, agents = get_stream_writer(), state["topo"], state["tick"], state["agents"]
    order = list(topo.nodes)
    states = {n: agents[n]["state"] for n in order}
    outgoing = [m for n in order for m in agents[n]["out"]]
    frames, counts, decisions = state["frames"], Counter(state["counts"]), state["decisions"]
    if tick:
        events = [e for n in order for e in agents[n]["events"]]
        for f in topo.spec.faults:
            if tick == f.start:
                events.insert(0, dict(tick=tick, node=f.target, kind="fault", txn="", level="bad",
                                      text=f"Coordinator injected a failure: {f.type.replace('_', ' ')}"))
            if tick == f.end:
                events.insert(0, dict(tick=tick, node=f.target, kind="healed", txn="", level="good",
                                      text="Coordinator ended the failure"))
        counts.update(e["kind"] for e in events)
        decisions = decisions + [e for e in events if e["kind"] == "decision"]
        frame = engine.snapshot(topo, states, state["transit"] + outgoing, state["lost"], tick)
        frames = frames + [frame]
        emit(dict(type="frame", frame=frame, events=events))
        if tick >= engine.MAX_TICKS or engine.is_quiet(topo, states, state["transit"] + outgoing, tick):
            return dict(done=True, frames=frames, counts=dict(counts), decisions=decisions,
                        metrics=engine.summarise(topo, states, frames))
    inbox, transit, lost = engine.route(topo, tick + 1, outgoing, state["transit"])
    return dict(tick=tick + 1, inbox=inbox, transit=transit, lost=lost, frames=frames, counts=dict(counts),
                decisions=decisions)


def dispatch(state: SimState):
    if state["done"]:
        return "explorer"
    topo = state["topo"]
    return [Send(AGENT_FOR[n.kind], AgentInput(topo=topo, node=n.id, state=state["agents"][n.id]["state"],
                                               inbox=state["inbox"].get(n.id, []), tick=state["tick"]))
            for n in topo.nodes.values()]


def simple_agent(a: AgentInput) -> dict:
    """Clients, brokers and resources follow their protocol; they have no judgement calls to make."""
    new, out, events, _ = engine.step_node(a["topo"], a["node"], a["state"], a["inbox"], a["tick"])
    return dict(agents={a["node"]: dict(state=new, out=out, events=events)})


def service_agent(a: AgentInput, config: RunnableConfig) -> dict:
    """Runs its service, and decides how to react when it notices a dependency failing."""
    new, out, events, obs = engine.step_node(a["topo"], a["node"], a["state"], a["inbox"], a["tick"])
    if obs:
        brain, name, author = brain_of(config), a["topo"].name(a["node"]), "rules"
        strategy, reason = engine.rule_decision(obs)
        if brain and not brain.error:
            get_stream_writer()(dict(type="status", text=f"{name} agent is deciding how to react"))
            try:
                strategy, reason = brain.decide(name, dict(obs, dependency=a["topo"].name(obs["dependency"])))
                author = "claude"
            except BrainError as e:
                get_stream_writer()(dict(type="notice", text=f"{e}. Agents continue with built-in rules."))
        engine.apply_decision(new, obs, strategy, a["tick"])
        label = dict(retry="keep retrying", backoff="back off", fail_fast="fail fast")[strategy]
        events.append(dict(tick=a["tick"], node=a["node"], kind="decision", txn="", level="info", author=author,
                           strategy=strategy, text=f"Decided to {label}: {reason}"))
    return dict(agents={a["node"]: dict(state=new, out=out, events=events)})


def explorer(state: SimState) -> dict:
    emit = get_stream_writer()
    emit(dict(type="status", text="Replaying the same failure with other protections"))
    rows = what_if(state["spec"])
    emit(dict(type="what_if", rows=rows, metrics=state["metrics"]))
    return dict(rows=rows)


def analyst(state: SimState, config: RunnableConfig) -> dict:
    emit, brain, spec = get_stream_writer(), brain_of(config), state["spec"]
    report = write_report(spec, state["metrics"], state["rows"], state["counts"])
    if brain and not brain.error:
        emit(dict(type="status", text="Coordinator is writing the report"))
        facts = json.dumps(dict(
            system=spec.model_dump(exclude={"notes"}), concepts=CONCEPTS, measured=state["metrics"],
            event_counts=state["counts"], decisions=[dict(tick=d["tick"], node=d["node"], text=d["text"]) for d in state["decisions"]],
            baseline_findings=report["findings"], tested_recommendations=report["recommendations"], what_if=[{k: r[k] for k in ("label", "best", "metrics")} for r in state["rows"]]))
        try:
            out = brain.report(facts)
            texts = {x.concept: x.explanation for x in out.findings}
            for finding in report["findings"]:  # the status stays measured; only the explanation is Claude's
                finding["text"] = texts.get(finding["concept"], finding["text"])
            report.update(verdict=out.verdict, story=out.story, recommendations=out.recommendations, author="claude")
        except BrainError as e:
            emit(dict(type="notice", text=f"{e}. The report was written with built-in rules."))
    emit(dict(type="report", report=report, metrics=state["metrics"], counts=state["counts"]))
    return {}


def build():
    g = StateGraph(SimState)
    g.add_node("architect", architect)
    g.add_node("coordinator", coordinator)
    for name in ("client_agent", "broker_agent", "resource_agent"):
        g.add_node(name, simple_agent)
        g.add_edge(name, "coordinator")
    g.add_node("service_agent", service_agent)
    g.add_edge("service_agent", "coordinator")
    g.add_node("explorer", explorer)
    g.add_node("analyst", analyst)
    g.add_edge(START, "architect")
    g.add_edge("architect", "coordinator")
    g.add_conditional_edges("coordinator", dispatch, sorted(set(AGENT_FOR.values())) + ["explorer"])
    g.add_edge("explorer", "analyst")
    g.add_edge("analyst", END)
    return g.compile()


GRAPH = build()


def simulate(description: str = "", spec: Optional[Spec] = None, brain: Optional[Brain] = None) -> Iterator[dict]:
    """Yields stream events: status, notice, spec, frame, what_if, report."""
    config = {"configurable": {"brain": brain}, "recursion_limit": engine.MAX_TICKS * 2 + 20}
    yield from GRAPH.stream(dict(description=description, spec=spec), config, stream_mode="custom")

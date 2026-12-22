"""Shared data model. Python 3.9 compatible, so Optional[] rather than X | None."""
from typing import Dict, List, Literal, Optional, Set, Tuple

from pydantic import BaseModel, Field

NodeKind = Literal["client", "service", "broker", "database", "cache", "external"]
FaultType = Literal["outage", "latency", "ack_loss", "partition", "poison", "slow"]
Strategy = Literal["retry", "backoff", "fail_fast"]

PASSIVE = ("database", "cache", "external")
MAX_NODES = 12


class Node(BaseModel):
    id: str
    name: str
    kind: NodeKind
    assumed: bool = False  # added by the architect, not mentioned by the user


class Edge(BaseModel):
    """sync: source calls target and waits. event: source publishes to target through a broker."""

    source: str
    target: str
    kind: Literal["sync", "event"] = "sync"
    via: Optional[str] = None  # broker id, event edges only


class Patterns(BaseModel):
    idempotency: bool = False
    outbox: bool = False
    dlq: bool = False
    circuit_breaker: bool = False
    max_retries: int = Field(2, ge=0, le=8)


class Fault(BaseModel):
    type: FaultType = "outage"
    target: str
    start: int = Field(8, ge=1, le=40)
    duration: int = Field(16, ge=1, le=40)

    def active(self, tick: int) -> bool:
        return self.start <= tick < self.start + self.duration

    @property
    def end(self) -> int:
        return self.start + self.duration


class Spec(BaseModel):
    title: str = "Distributed system"
    nodes: List[Node]
    edges: List[Edge]
    patterns: Patterns = Patterns()
    faults: List[Fault] = Field(default_factory=list, max_length=4)
    notes: List[str] = Field(default_factory=list)


class SpecError(ValueError):
    """The description or spec cannot be simulated; the message is shown to the user."""


def normalise(spec: Spec) -> Spec:
    """Make any spec (LLM, parser or browser) safe to run: valid references, no loops, a client."""
    spec = spec.model_copy(deep=True)
    seen: Set[str] = set()
    nodes: List[Node] = []
    for n in spec.nodes:
        if n.id and n.id not in seen:
            seen.add(n.id)
            nodes.append(n)
    if len(nodes) > MAX_NODES:
        raise SpecError(f"That is {len(nodes)} components; the simulator handles up to {MAX_NODES}.")
    kinds = {n.id: n.kind for n in nodes}
    names = {n.id: n.name for n in nodes}
    services = [n.id for n in nodes if n.kind == "service"]
    if not services:
        raise SpecError("I could not find a service to simulate. Name at least one, e.g. “payment service”.")

    edges: List[Edge] = []
    keys: Set[Tuple[str, str, str]] = set()
    for e in spec.edges:
        if e.source not in kinds or e.target not in kinds or e.source == e.target:
            continue
        if kinds[e.source] not in ("client", "service") or kinds[e.target] in ("client", "broker"):
            continue
        if e.kind == "event":
            if kinds.get(e.via or "") != "broker" or kinds[e.source] != "service" or kinds[e.target] != "service":
                continue
        else:
            e.via = None
        key = (e.source, e.target, e.kind)
        if key not in keys:
            keys.add(key)
            edges.append(e)

    # Drop edges that close a loop: a cyclic call graph would never finish a transaction.
    kept: List[Edge] = []
    for e in edges:
        reach, stack = set(), [e.target]
        while stack:
            cur = stack.pop()
            if cur not in reach:
                reach.add(cur)
                stack.extend(k.target for k in kept if k.source == cur)
        if e.source in reach:
            spec.notes.append(f"Ignored {names[e.source]} → {names[e.target]} because it closes a loop.")
        else:
            kept.append(e)
    edges = kept

    clients = [n.id for n in nodes if n.kind == "client"]
    if len(clients) > 1:
        nodes = [n for n in nodes if n.id not in clients[1:]]
        edges = [e for e in edges if e.source not in clients[1:]]
    client = clients[0] if clients else "client"
    if not clients:
        nodes.insert(0, Node(id=client, name="Client", kind="client", assumed=True))
    if not any(e.source == client for e in edges):
        incoming = {e.target for e in edges}
        entry = next((s for s in services if s not in incoming), services[0])
        edges.insert(0, Edge(source=client, target=entry))

    used = {e.source for e in edges} | {e.target for e in edges} | {e.via for e in edges}
    for n in nodes:
        if n.id not in used:
            spec.notes.append(f"{n.name} is not connected to anything, so it was left out.")
    nodes = [n for n in nodes if n.id in used]
    ids = {n.id for n in nodes}
    faults = [f for f in spec.faults if f.target in ids and f.target != client]
    if spec.faults and not faults:
        raise SpecError("The failing component is not part of the simulated system.")
    spec.nodes, spec.edges, spec.faults = nodes, edges, faults
    return spec


def index(spec: Spec) -> Dict[str, Node]:
    return {n.id: n for n in spec.nodes}

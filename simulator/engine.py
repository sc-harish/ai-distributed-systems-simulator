"""Deterministic message-passing engine.

Every component is an actor: step_node(state, inbox) -> new state, messages, events.
Actors only see their own state and their own messages. The LangGraph agents and the
headless what-if runs both call exactly this code, so their results are comparable.

An operation id ("T7>payment>ledger") names one business effect along one path. It is
stable across retries, which is what makes duplicates and missing effects countable.
"""
import copy
from collections import Counter
from typing import Any, Callable, Dict, List, Optional, Tuple

from .models import PASSIVE, Spec, index

LOAD_END = 30  # the client issues one transaction per tick up to here
MAX_TICKS = 110
CLIENT_RETRIES = 2
CAPACITY = 6
FAILURES_BEFORE_REACTING = 2
BREAKER_COOLDOWN = 4


class Topology:
    """Read-only routing and timing facts derived from the spec."""

    def __init__(self, spec: Spec):
        self.spec = spec
        self.nodes = index(spec)
        self.client = next(n.id for n in spec.nodes if n.kind == "client")
        self.sync = {n: [e.target for e in spec.edges if e.source == n and e.kind == "sync"] for n in self.nodes}
        self.via: Dict[str, List[str]] = {}
        self.subs: Dict[Tuple[str, str], List[str]] = {}
        for e in spec.edges:
            if e.kind == "event":
                self.via.setdefault(e.source, [])
                if e.via not in self.via[e.source]:
                    self.via[e.source].append(e.via)
                self.subs.setdefault((e.via, e.source), []).append(e.target)
        self._rtt: Dict[str, int] = {}

    def rtt(self, node: str) -> int:
        """Healthy round trip in ticks for a call to this node."""
        if node not in self._rtt:
            deps = self.sync.get(node, [])
            publish = 2 if self.via.get(node) and not self.spec.patterns.outbox else 0
            self._rtt[node] = 2 + max([self.rtt(d) for d in deps] or [0]) + publish
        return self._rtt[node]

    def name(self, node: str) -> str:
        return self.nodes[node].name


def txn_of(op: str) -> str:
    return op.split(">")[0]


def new_state(kind: str) -> Dict[str, Any]:
    base: Dict[str, Any] = {"seq": 0}
    if kind == "client":
        base.update(txns={}, issued=0)
    elif kind == "broker":
        base.update(queues={}, dlq=[])
    else:
        base.update(queue=[], work={}, effects={}, committed_at={}, done=[], outbox=[],
                    streak={}, breaker={}, strategy="retry", decided={}, lost=[])
    return base


class Ctx:
    """What one actor may use during one tick."""

    def __init__(self, topo: Topology, node: str, state: Dict[str, Any], tick: int, faults):
        self.topo, self.node, self.s, self.tick = topo, node, state, tick
        self.p = topo.spec.patterns
        self.faults = [f.type for f in faults if f.target == node]
        self.out: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []

    def send(self, dst: str, type_: str, op: str, **extra) -> None:
        self.out.append(dict(src=self.node, dst=dst, type=type_, op=op, **extra))

    def log(self, kind: str, text: str, op: str = "", level: str = "info") -> None:
        self.events.append(dict(tick=self.tick, node=self.node, kind=kind, text=text,
                                txn=txn_of(op) if op else "", level=level))

    def next_id(self) -> str:
        self.s["seq"] += 1
        return f"{self.node}#{self.s['seq']}"

    def backoff(self, attempt: int) -> int:
        return 1 if self.s.get("strategy") == "retry" else min(2 ** attempt, 6)


# ---------------------------------------------------------------- client

def step_client(c: Ctx, inbox) -> None:
    s, entry = c.s, c.topo.sync[c.node]
    timeout = max(c.topo.rtt(e) for e in entry) + 6
    for m in inbox:
        t = s["txns"].get(txn_of(m["op"]))
        if not t or t["status"] != "pending":
            continue
        if m["ok"]:
            t["waiting"] = [x for x in t["waiting"] if x != m["src"]]
            if not t["waiting"]:
                t["status"] = "ok"
        else:
            t["retry_at"] = min(t.get("retry_at") or 10 ** 6, c.tick + 2)
    for txn, t in s["txns"].items():
        if t["status"] != "pending":
            continue
        timed_out = not t.get("retry_at") and c.tick - t["sent"] >= timeout
        if timed_out or (t.get("retry_at") and c.tick >= t["retry_at"]):
            if t["attempt"] > CLIENT_RETRIES:
                t["status"] = "failed"
                c.log("client_gave_up", f"{txn}: gave up after {t['attempt']} attempts and saw an error", txn, "bad")
                continue
            t.update(attempt=t["attempt"] + 1, sent=c.tick, retry_at=None)
            why = "no answer" if timed_out else "got an error"
            c.log("client_retry", f"{txn}: {why}, retrying the same request (attempt {t['attempt']})", txn, "warn")
            for e in t["waiting"]:
                c.send(e, "request", f"{txn}>{e}", call=txn)
    if c.tick <= LOAD_END:
        s["issued"] += 1
        txn = f"T{s['issued']}"
        s["txns"][txn] = dict(status="pending", attempt=1, sent=c.tick, retry_at=None, waiting=list(entry))
        for e in entry:
            c.send(e, "request", f"{txn}>{e}", call=txn)


# ---------------------------------------------------------------- broker

def step_broker(c: Ctx, inbox) -> None:
    s, p = c.s, c.p
    for m in inbox:
        if m["type"] == "publish":
            for consumer in c.topo.subs.get((c.node, m["src"]), []):
                op = f"{m['op']}>{consumer}"
                q = s["queues"].setdefault(consumer, [])
                if any(e["op"] == op for e in q):
                    c.log("dup_publish", f"{txn_of(op)}: stored a second copy for {c.topo.name(consumer)}", op, "warn")
                q.append(dict(id=c.next_id(), op=op, nacks=0, tries=0, sent=None, ready=c.tick))
            c.send(m["src"], "puback", m["op"], call=m["call"], ok=True)
            continue
        q = s["queues"].get(m["src"], [])
        entry = next((e for e in q if e["id"] == m["call"]), None)
        if entry is None:
            continue
        if m["ok"]:
            q.remove(entry)
            continue
        entry["nacks"] += 1
        entry["sent"] = None
        entry["ready"] = c.tick + min(2 ** entry["nacks"], 6)
        if p.dlq and entry["nacks"] > p.max_retries:
            q.remove(entry)
            s["dlq"].append(dict(op=entry["op"], consumer=m["src"]))
            c.log("dead_letter", f"{txn_of(m['op'])}: rejected {entry['nacks']} times by "
                  f"{c.topo.name(m['src'])}, moved to the dead-letter queue", m["op"], "warn")
        else:
            c.log("nack", f"{txn_of(m['op'])}: {c.topo.name(m['src'])} rejected it "
                  f"({entry['nacks']}), redelivering later", m["op"], "warn")

    all_faults = c.topo.spec.faults
    if s["dlq"] and all_faults and c.tick >= max(f.end for f in all_faults) + 3:
        for d in s["dlq"]:
            s["queues"].setdefault(d["consumer"], []).append(
                dict(id=c.next_id(), op=d["op"], nacks=0, tries=0, sent=None, ready=c.tick))
        c.log("redrive", f"Fault fixed: replayed {len(s['dlq'])} dead-lettered message(s)", level="good")
        s["dlq"] = []

    limit = 1 if "slow" in c.faults else CAPACITY
    for consumer, q in s["queues"].items():
        ack_timeout = c.topo.rtt(consumer) + 4
        for e in q:
            if e["sent"] is not None and c.tick - e["sent"] >= ack_timeout:
                e["sent"], e["ready"] = None, c.tick
        # Without a DLQ the consumer retries a rejected message in place, holding up its partition.
        blocked = None if p.dlq else next((e for e in q if e["nacks"]), None)
        candidates = [blocked] if blocked else q
        room = min(limit, CAPACITY - sum(1 for e in q if e["sent"] is not None))
        for e in candidates:
            if room <= 0:
                break
            if e["sent"] is None and e["ready"] <= c.tick:
                if e["tries"]:
                    c.log("redelivery", f"{txn_of(e['op'])}: no ack from {c.topo.name(consumer)}, "
                          "delivering it again", e["op"], "warn")
                e["sent"] = c.tick
                e["tries"] += 1
                room -= 1
                c.send(consumer, "deliver", e["op"], call=e["id"])


# ---------------------------------------------------------------- services, databases, externals

def reply(c: Ctx, origin: Dict[str, Any], ok: bool) -> None:
    type_ = "ack" if origin["type"] == "deliver" else "response"
    c.send(origin["src"], type_ if ok or type_ == "response" else "nack", origin["op"], call=origin["call"], ok=ok)


def dependency_failed(c: Ctx, dep: str) -> None:
    c.s["streak"][dep] = c.s["streak"].get(dep, 0) + 1
    if c.s["strategy"] == "fail_fast" and c.s["streak"][dep] >= FAILURES_BEFORE_REACTING:
        if c.s["breaker"].get(dep, 0) <= c.tick:
            c.log("breaker_open", f"Circuit to {c.topo.name(dep)} opened for {BREAKER_COOLDOWN} ticks", level="warn")
        c.s["breaker"][dep] = c.tick + BREAKER_COOLDOWN


def dependency_ok(c: Ctx, dep: str) -> None:
    if c.s["breaker"].pop(dep, None) is not None:
        c.log("breaker_closed", f"{c.topo.name(dep)} answered again, circuit closed", level="good")
    c.s["streak"][dep] = 0


def finish(c: Ctx, wid: str, ok: bool) -> None:
    work = c.s["work"].pop(wid)
    for origin in work["origins"]:
        reply(c, origin, ok)


def commit(c: Ctx, wid: str) -> None:
    """Apply the local business effect, then get the event out (or hand it to the outbox)."""
    s, work = c.s, c.s["work"][wid]
    op = work["op"]
    s["effects"][op] = s["effects"].get(op, 0) + 1
    s["committed_at"].setdefault(op, c.tick)
    if s["effects"][op] > 1:
        c.log("duplicate_effect", f"{txn_of(op)}: applied {s['effects'][op]} times", op, "bad")
    else:
        c.log("commit", f"{txn_of(op)}: committed", op, "good")
    if c.p.idempotency:
        s["done"].append(op)
    brokers = c.topo.via.get(c.node, [])
    if not brokers:
        finish(c, wid, True)
    elif c.p.outbox:
        for b in brokers:
            s["outbox"].append(dict(id=c.next_id(), op=op, broker=b, attempt=0, sent=None, ready=c.tick))
        finish(c, wid, True)
    else:
        work["stage"] = "publish"
        work["calls"] = {b: dict(id=c.next_id(), attempt=0, sent=None, ready=c.tick, ok=False) for b in brokers}


def drive_calls(c: Ctx, wid: str) -> None:
    work = c.s["work"][wid]
    publishing = work["stage"] == "publish"
    for dep, call in work["calls"].items():
        if call["ok"]:
            continue
        timeout = (2 if publishing else c.topo.rtt(dep)) + 1
        failed = call.pop("error", False)
        if call["sent"] is not None and (failed or c.tick - call["sent"] >= timeout):
            call["sent"] = None
            dependency_failed(c, dep)
            if call["attempt"] > c.p.max_retries:
                if publishing:
                    c.log("publish_failed", f"{txn_of(work['op'])}: committed locally but the event never reached "
                          f"{c.topo.name(dep)}", work["op"], "bad")
                else:
                    c.log("call_failed", f"{txn_of(work['op'])}: gave up on {c.topo.name(dep)} after "
                          f"{call['attempt']} attempts", work["op"], "bad")
                finish(c, wid, False)
                return
            call["ready"] = c.tick + c.backoff(call["attempt"])
        if call["sent"] is None and call["ready"] <= c.tick:
            if call["attempt"]:
                c.log("retry", f"{txn_of(work['op'])}: {'publish to' if publishing else 'call to'} "
                      f"{c.topo.name(dep)} failed, retry {call['attempt']}", work["op"], "warn")
            call["attempt"] += 1
            call["sent"] = c.tick
            if publishing:
                c.send(dep, "publish", work["op"], call=call["id"])
            else:
                c.send(dep, "request", f"{work['op']}>{dep}", call=call["id"])
    if work["calls"] and all(x["ok"] for x in work["calls"].values()):
        if publishing:
            finish(c, wid, True)
        else:
            commit(c, wid)
            if wid in c.s["work"]:
                drive_calls(c, wid)


def step_service(c: Ctx, inbox) -> None:
    s, p = c.s, c.p
    for m in inbox:
        if m["type"] in ("request", "deliver"):
            s["queue"].append(m)
            continue
        for item in s["outbox"]:
            if item["id"] == m["call"]:
                s["outbox"].remove(item)
                dependency_ok(c, m["src"])
                break
        for work in s["work"].values():
            call = work["calls"].get(m["src"])
            if call and call["id"] == m["call"]:
                if m["ok"]:
                    call["ok"] = True
                    dependency_ok(c, m["src"])
                else:
                    call["error"] = True

    # Dependencies a request cannot finish without. The outbox removes brokers from this list.
    needs = c.topo.sync.get(c.node, []) + ([] if p.outbox else c.topo.via.get(c.node, []))
    capacity = (1 if c.tick % 3 == 0 else 0) if "slow" in c.faults else CAPACITY
    batch, s["queue"] = s["queue"][:capacity], s["queue"][capacity:]
    for m in batch:
        op = m["op"]
        n = int(txn_of(op)[1:])
        if "poison" in c.faults and n % 4 == 0:
            c.log("poison", f"{txn_of(op)}: could not process this message", op, "bad")
            reply(c, m, False)
            continue
        if p.idempotency:
            if op in s["done"]:
                running = next((w for w in s["work"].values() if w["op"] == op), None)
                c.log("duplicate_suppressed", f"{txn_of(op)}: already applied, duplicate ignored", op, "good")
                if running:
                    running["origins"].append(m)
                else:
                    reply(c, m, True)
                continue
            running = next((w for w in s["work"].values() if w["op"] == op), None)
            if running:
                running["origins"].append(m)
                continue
        opened = next((d for d in needs if s["breaker"].get(d, 0) > c.tick), None)
        if opened:
            c.log("rejected_fast", f"{txn_of(op)}: refused before doing any work, circuit to "
                  f"{c.topo.name(opened)} is open", op, "warn")
            reply(c, m, False)
            continue
        wid = c.next_id()
        s["work"][wid] = dict(op=op, origins=[m], stage="calls", calls={
            d: dict(id=c.next_id(), attempt=0, sent=None, ready=c.tick, ok=False)
            for d in c.topo.sync.get(c.node, [])})
        if not s["work"][wid]["calls"]:
            commit(c, wid)
    for wid in list(s["work"]):
        if wid in s["work"]:
            drive_calls(c, wid)

    # Outbox relay: never gives up, because the event is already durable next to the data.
    room = CAPACITY
    for item in s["outbox"]:
        if item["sent"] is not None and c.tick - item["sent"] >= 3:
            item["sent"] = None
            dependency_failed(c, item["broker"])
            item["ready"] = c.tick + c.backoff(item["attempt"])
        if item["sent"] is None and item["ready"] <= c.tick and room:
            if item["attempt"] == 1:
                c.log("outbox_retry", f"{txn_of(item['op'])}: event waiting in the outbox for "
                      f"{c.topo.name(item['broker'])}", item["op"], "warn")
            item["attempt"] += 1
            item["sent"] = c.tick
            room -= 1
            c.send(item["broker"], "publish", item["op"], call=item["id"])


def step_passive(c: Ctx, inbox) -> None:
    """Databases, caches and third parties: do the work, answer, never call out."""
    s = c.s
    s["queue"].extend(inbox)
    capacity = (1 if c.tick % 3 == 0 else 0) if "slow" in c.faults else CAPACITY * 2
    batch, s["queue"] = s["queue"][:capacity], s["queue"][capacity:]
    external = c.topo.nodes[c.node].kind == "external"
    for m in batch:
        op = m["op"]
        if "poison" in c.faults and int(txn_of(op)[1:]) % 4 == 0:
            c.log("poison", f"{txn_of(op)}: request rejected", op, "bad")
            reply(c, m, False)
            continue
        if external:  # storage writes are keyed upserts; third-party side effects are not
            if c.p.idempotency and op in s["effects"]:
                c.log("duplicate_suppressed", f"{txn_of(op)}: idempotency key seen before, not repeated", op, "good")
            else:
                s["effects"][op] = s["effects"].get(op, 0) + 1
                if s["effects"][op] > 1:
                    c.log("duplicate_effect", f"{txn_of(op)}: performed {s['effects'][op]} times", op, "bad")
        reply(c, m, True)


# ---------------------------------------------------------------- one actor, one tick

def step_node(topo: Topology, node: str, state: Dict[str, Any], inbox, tick: int):
    """Returns (state, messages, events, observation). observation is set when the actor needs a decision."""
    state = copy.deepcopy(state)
    active = [f for f in topo.spec.faults if f.active(tick)]
    c = Ctx(topo, node, state, tick, active)
    kind = topo.nodes[node].kind
    if "outage" in c.faults:
        if kind == "service" and (state["work"] or state["queue"]):
            c.log("crash", f"Went down with {len(state['work']) + len(state['queue'])} request(s) in memory", level="bad")
            state["work"], state["queue"] = {}, []
            for item in state["outbox"]:
                item["sent"] = None
        return state, [], c.events, None
    {"client": step_client, "broker": step_broker, "service": step_service}.get(kind, step_passive)(c, inbox)
    return state, c.out, c.events, observe(topo, node, state) if kind == "service" else None


def observe(topo: Topology, node: str, state: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """A service reacts once per failing dependency, using only what it can see itself."""
    for dep, streak in state["streak"].items():
        if streak >= FAILURES_BEFORE_REACTING and dep not in state["decided"]:
            is_broker = topo.nodes[dep].kind == "broker"
            return dict(node=node, dependency=dep, dependency_kind=topo.nodes[dep].kind, consecutive_failures=streak,
                        outbox_absorbs_it=is_broker and topo.spec.patterns.outbox,
                        in_flight=len(state["work"]), outbox_depth=len(state["outbox"]),
                        options=["retry", "backoff"] + (["fail_fast"] if topo.spec.patterns.circuit_breaker else []))
    return None


def rule_decision(obs: Dict[str, Any]) -> Tuple[str, str]:
    if obs["outbox_absorbs_it"]:
        return "backoff", "Events are safe in my outbox, so I can keep accepting work and drain it gently later."
    if "fail_fast" in obs["options"]:
        return "fail_fast", "I cannot complete work without this dependency, so I refuse early instead of half-finishing."
    if obs["dependency_kind"] == "broker":
        return "retry", "I have already committed and have no outbox, so all I can do is keep retrying the publish."
    return "backoff", "Hammering a struggling dependency makes it worse, so I space out my retries."


def apply_decision(state: Dict[str, Any], obs: Dict[str, Any], strategy: str, tick: int) -> None:
    if strategy not in obs["options"]:
        strategy = rule_decision(obs)[0]
    state["strategy"] = strategy
    state["decided"][obs["dependency"]] = strategy
    if strategy == "fail_fast":
        state["breaker"][obs["dependency"]] = tick + BREAKER_COOLDOWN


# ---------------------------------------------------------------- the network

def route(topo: Topology, tick: int, outgoing, transit):
    """Queue new messages, then return (due by recipient, still travelling, lost count)."""
    active = {(f.target, f.type) for f in topo.spec.faults if f.active(tick)}
    down = {t for t, k in active if k in ("outage", "partition")}
    for m in outgoing:
        extra = 8 if (m["src"], "latency") in active else 0
        transit = transit + [dict(m, at=tick + extra)]
    inbox: Dict[str, List[Dict[str, Any]]] = {}
    travelling, lost = [], 0
    counts: Counter = Counter()
    for m in transit:
        if m["at"] > tick:
            travelling.append(m)
            continue
        ack = m["type"] in ("response", "ack", "puback")
        if ack and (m["src"], "ack_loss") in active:
            counts[m["src"]] += 1
            if (counts[m["src"]] + tick) % 2:
                lost += 1
                continue
        if m["src"] in down or m["dst"] in down:
            lost += 1
            continue
        inbox.setdefault(m["dst"], []).append(m)
    return inbox, travelling, lost


# ---------------------------------------------------------------- measuring

def missing_effects(topo: Topology, states) -> List[str]:
    """Downstream effects that should exist, because upstream committed, but do not (yet)."""
    out = []
    for (_, producer), consumers in topo.subs.items():
        for op in states[producer]["effects"]:
            out += [f"{op}>{c}" for c in consumers if f"{op}>{c}" not in states[c]["effects"]]
    return out


def snapshot(topo: Topology, states, transit, lost: int, tick: int) -> Dict[str, Any]:
    active = {f.target: f.type for f in topo.spec.faults if f.active(tick)}
    nodes = {}
    for n, node in topo.nodes.items():
        s = states[n]
        info: Dict[str, Any] = {"status": active.get(n, "healthy")}
        if node.kind == "broker":
            info.update(backlog=sum(len(q) for q in s["queues"].values()), dlq=len(s["dlq"]))
        elif node.kind == "client":
            info.update(waiting=sum(t["status"] == "pending" for t in s["txns"].values()))
        else:
            info.update(busy=len(s["work"]) + len(s["queue"]), outbox=len(s["outbox"]),
                        effects=sum(s["effects"].values()),
                        duplicates=sum(v - 1 for v in s["effects"].values()),
                        breaker=any(v > tick for v in s["breaker"].values()))
        nodes[n] = info
    txns = states[topo.client]["txns"].values()
    return dict(
        tick=tick, nodes=nodes, lost_messages=lost,
        inconsistent=len({txn_of(o) for o in missing_effects(topo, states)}),
        backlog=sum(i.get("backlog", 0) for i in nodes.values()),
        outbox=sum(i.get("outbox", 0) for i in nodes.values()),
        dlq=sum(i.get("dlq", 0) for i in nodes.values()),
        duplicates=sum(i.get("duplicates", 0) for i in nodes.values()),
        ok=sum(t["status"] == "ok" for t in txns), failed=sum(t["status"] == "failed" for t in txns),
        messages=[dict(src=m["src"], dst=m["dst"], type=m["type"], txn=txn_of(m["op"])) for m in transit],
    )


def is_quiet(topo: Topology, states, transit, tick: int) -> bool:
    if tick <= LOAD_END or any(tick < f.end + 4 for f in topo.spec.faults) or transit:
        return False
    for n, node in topo.nodes.items():
        s = states[n]
        if node.kind == "client" and any(t["status"] == "pending" for t in s["txns"].values()):
            return False
        if node.kind == "broker" and (s["dlq"] or any(s["queues"].values())):
            return False
        if node.kind not in ("client", "broker") and (s["work"] or s["queue"] or s["outbox"]):
            return False
    return True


def summarise(topo: Topology, states, frames) -> Dict[str, Any]:
    client = states[topo.client]["txns"]
    affected = {o for n in topo.nodes.values() if n.kind in ("service", "external") for o in states[n.id]["effects"]}
    failed = {t for t, v in client.items() if v["status"] == "failed"}
    ghosts = sorted({txn_of(o) for o in affected} & failed, key=lambda t: int(t[1:]))
    dup_ops = [o for n in topo.nodes.values() if n.kind in ("service", "external")
               for o, v in states[n.id]["effects"].items() if v > 1]
    missing = missing_effects(topo, states)
    pending = [m for n in topo.nodes.values() if n.kind == "broker"
               for m in [e["op"] for q in states[n.id]["queues"].values() for e in q]
               + [d["op"] for d in states[n.id]["dlq"]]]
    pending += [i["op"] for n in topo.nodes.values() if n.kind == "service" for i in states[n.id]["outbox"]]
    stuck = [o for o in missing if any(o == p or o.startswith(p + ">") for p in pending)]
    lost = [o for o in missing if o not in stuck]
    healed = max([f.end for f in topo.spec.faults] or [0])
    # A healthy asynchronous system is always a little behind. Recovery means back to that level.
    first = min([f.start for f in topo.spec.faults] or [0])
    normal = max([2] + [f["inconsistent"] for f in frames if f["tick"] < first])
    last_bad = max([f["tick"] for f in frames if f["inconsistent"] > normal] or [0])
    order = lambda ops: sorted({txn_of(o) for o in ops}, key=lambda t: int(t[1:]))
    return dict(
        issued=len(client), ok=sum(v["status"] == "ok" for v in client.values()), failed=len(failed),
        duplicate_effects=sum(v - 1 for n in topo.nodes.values() if n.kind in ("service", "external")
                              for v in states[n.id]["effects"].values()),
        duplicate_txns=order(dup_ops), lost_events=len(lost), lost_txns=order(lost), stuck_events=len(stuck),
        ghost_txns=ghosts, ghosts=len(ghosts),
        peak_backlog=max(f["backlog"] for f in frames), peak_outbox=max(f["outbox"] for f in frames),
        peak_dlq=max(f["dlq"] for f in frames), peak_inconsistent=max(f["inconsistent"] for f in frames),
        converged=not missing, recovery_ticks=max(0, last_bad + 1 - healed) if not missing else None,
        dropped_messages=sum(f["lost_messages"] for f in frames), ticks=frames[-1]["tick"],
    )


def run_headless(spec: Spec, decide: Callable = rule_decision):
    """The same loop the graph runs, without agents or streaming. Used for what-if runs and tests."""
    topo = Topology(spec)
    states = {n: new_state(k.kind) for n, k in topo.nodes.items()}
    outgoing, transit, frames, events = [], [], [], []
    for tick in range(1, MAX_TICKS + 1):
        inbox, transit, lost = route(topo, tick, outgoing, transit)
        outgoing = []
        for n in topo.nodes:
            states[n], out, ev, obs = step_node(topo, n, states[n], inbox.get(n, []), tick)
            if obs:
                apply_decision(states[n], obs, decide(obs)[0], tick)
            outgoing += out
            events += ev
        frames.append(snapshot(topo, states, transit + outgoing, lost, tick))
        if is_quiet(topo, states, transit + outgoing, tick):
            break
    return summarise(topo, states, frames), frames, events

"""Turns measurements into findings. All numbers come from the engine."""
from itertools import product
from typing import Any, Dict, List, Optional

from .engine import run_headless
from .models import Patterns, Spec, index

CONCEPTS = ["Message duplication", "Consumer retries", "Idempotency", "Transactional outbox", "Dead-letter queue",
            "Eventual consistency", "Recovery"]
VARIANTS = [
    ("No protection", {}),
    ("Idempotency only", dict(idempotency=True)),
    ("Outbox only", dict(outbox=True)),
    ("Idempotency + outbox", dict(idempotency=True, outbox=True)),
    ("Idempotency + outbox + DLQ", dict(idempotency=True, outbox=True, dlq=True)),
    ("All, with circuit breaker", dict(idempotency=True, outbox=True, dlq=True, circuit_breaker=True)),
]


NAMES = dict(idempotency="idempotency", outbox="the transactional outbox", dlq="the dead-letter queue",
             circuit_breaker="the circuit breaker")


def defects(m: Dict[str, Any]) -> tuple:
    """Lower is better: wrong data first, then unhappy clients, then time to recover."""
    return (m["lost_events"] + m["stuck_events"], m["duplicate_effects"], m["ghosts"], m["failed"],
            m["recovery_ticks"] if m["recovery_ticks"] is not None else 999)


def what_if(spec: Spec) -> List[Dict[str, Any]]:
    rows = []
    for label, on in VARIANTS:
        p = Patterns(max_retries=spec.patterns.max_retries, **on)
        metrics, _, _ = run_headless(spec.model_copy(update={"patterns": p}))
        rows.append(dict(label=label, patterns=p.model_dump(), current=p == spec.patterns, metrics=metrics))
    best = min(defects(r["metrics"]) for r in rows)
    winner = next(r for r in rows if defects(r["metrics"]) == best)  # first match uses the fewest patterns
    for r in rows:
        r["best"] = r is winner
    return rows


def smallest_fix(spec: Spec, current: Dict[str, Any]):
    """The fewest switches to flip, from the user's own setup, to reach the best result available.

    Starting from the user's setup matters: a pattern this failure never exercised is not a pattern to remove.
    """
    best, best_key = None, (defects(current), 0)
    for combo in product((False, True), repeat=len(NAMES)):
        on = dict(zip(NAMES, combo))
        flips = [k for k in NAMES if on[k] != getattr(spec.patterns, k)]
        if flips:
            m, _, _ = run_headless(spec.model_copy(update={"patterns": spec.patterns.model_copy(update=on)}))
            if (defects(m), len(flips)) < best_key:
                best, best_key = (flips, on, m), (defects(m), len(flips))
    return best


def plural(n: int, one: str, many: Optional[str] = None) -> str:
    return f"{n} {one if n == 1 else many or one + 's'}"


def write_report(spec: Spec, m: Dict[str, Any], rows, counts: Dict[str, int]) -> Dict[str, Any]:
    p, names = spec.patterns, {k: v.name for k, v in index(spec).items()}
    has_broker = any(n.kind == "broker" for n in spec.nodes)
    fault = spec.faults[0] if spec.faults else None
    f: List[Dict[str, str]] = []

    def add(concept: str, status: str, text: str) -> None:
        f.append(dict(concept=concept, status=status, text=text))

    extra = counts.get("dup_publish", 0) + counts.get("redelivery", 0)
    dup = m["duplicate_effects"]
    if dup:
        add(CONCEPTS[0], "bad", f"Retries applied work more than once: {plural(dup, 'extra effect')} across "
            f"{plural(len(m['duplicate_txns']), 'transaction')}. A sender that hears nothing cannot tell “not done” from “done, answer lost”.")
    elif extra or counts.get("duplicate_suppressed"):
        add(CONCEPTS[0], "good", "Messages were delivered more than once, but no effect was applied twice.")
    else:
        add(CONCEPTS[0], "good", "No duplicates appeared in this run.")

    retries = {k: counts.get(k, 0) for k in ("client_retry", "retry", "redelivery", "nack")}
    if any(retries.values()):
        add(CONCEPTS[1], "info", f"{plural(retries['client_retry'], 'client retry', 'client retries')}, "
            f"{plural(retries['retry'], 'service retry', 'service retries')}, "
            f"{plural(retries['redelivery'], 'broker redelivery', 'broker redeliveries')} and "
            f"{plural(retries['nack'], 'rejected message')}.")
    else:
        add(CONCEPTS[1], "good", "Nothing had to be retried.")

    hidden = counts.get("duplicate_suppressed", 0)
    if p.idempotency:
        add(CONCEPTS[2], "good", f"On. It ignored {plural(hidden, 'repeated request')}." + (
            " It also hid a problem: retried requests were answered “already done”, so their lost events were never sent again."
            if m["lost_events"] else ""))
    else:
        add(CONCEPTS[2], "bad" if dup else "info", "Off. " + (
            "Nothing recognised repeats, so each retry did the work again." if dup else "This failure did not expose the gap."))

    if not has_broker:
        add(CONCEPTS[3], "info", "Not applicable: nothing here publishes events.")
    elif p.outbox:
        add(CONCEPTS[3], "good", f"On. Up to {plural(m['peak_outbox'], 'event')} waited in the outbox, stored in the same "
            "transaction as the data, and none was lost." if not m["lost_events"] else "On, but some events were still lost.")
    elif m["lost_events"]:
        add(CONCEPTS[3], "bad", f"Off. {plural(m['lost_events'], 'event')} vanished: the data was committed, the publish "
            "failed, and nothing remembered to send it.")
    else:
        add(CONCEPTS[3], "info", "Off. No event was lost, but only because retries happened to outlast the failure or repeat the work.")

    if not has_broker:
        add(CONCEPTS[4], "info", "Not applicable: there is no message queue.")
    elif m["peak_dlq"]:
        add(CONCEPTS[4], "good", f"On. Set aside up to {plural(m['peak_dlq'], 'message')} so others could pass, then replayed "
            "them after the fix.")
    elif counts.get("nack") and not p.dlq:
        add(CONCEPTS[4], "bad", f"Off. A rejected message was retried in place and blocked everything behind it; the backlog "
            f"reached {m['peak_backlog']}.")
    else:
        add(CONCEPTS[4], "info", f"{'On' if p.dlq else 'Off'}. No message was rejected often enough to need it. A DLQ helps "
            "with bad messages, not with a broker that is down.")

    if m["converged"]:
        add(CONCEPTS[5], "good" if has_broker else "info", (f"Services disagreed about up to {plural(m['peak_inconsistent'], 'transaction')} at "
            "once, and all of them agreed by the end.") if has_broker else "Everything here is synchronous, so there is no propagation delay to observe.")
    else:
        gap = m["lost_events"] + m["stuck_events"]
        add(CONCEPTS[5], "bad", f"Not reached. {plural(gap, 'downstream update')} never happened, so services permanently "
            "disagree until someone reconciles them.")

    if m["recovery_ticks"] is None:
        add(CONCEPTS[6], "bad", "The components came back, but the data did not heal. It needs a reconciliation job.")
    else:
        add(CONCEPTS[6], "good", "Consistency never fell behind its normal level once the failure ended." if not m["recovery_ticks"]
            else f"Back to normal {plural(m['recovery_ticks'], 'second')} after the failure ended.")

    fix = smallest_fix(spec, m)
    final = fix[1] if fix else p.model_dump()
    problems = []
    if m["lost_events"] + m["stuck_events"]:
        problems.append(f"{plural(m['lost_events'] + m['stuck_events'], 'downstream update')} never happened")
    if dup:
        problems.append(f"{plural(dup, 'effect was', 'effects were')} applied more than once")
    if m["ghosts"]:
        problems.append(f"{plural(m['ghosts'], 'transaction')} went through although the client saw an error")
    if m["failed"]:
        problems.append(f"{plural(m['failed'], 'request')} failed")
    if problems:
        verdict = "; ".join(problems)
        verdict = verdict[0].upper() + verdict[1:] + "."
    else:
        verdict = f"All {m['issued']} transactions completed exactly once and every service agrees."

    recs = []
    if fix:
        flips, on, b = fix
        turn_on, turn_off = [NAMES[k] for k in flips if on[k]], [NAMES[k] for k in flips if not on[k]]
        steps = (["add " + " and ".join(turn_on)] if turn_on else []) + (
            ["turn off or loosen " + " and ".join(turn_off)] if turn_off else [])
        step = " and ".join(steps)
        recs.append(f"{step[0].upper()}{step[1:]}. The same failure then ends with {plural(b['duplicate_effects'], 'duplicate')}, "
                    f"{plural(b['lost_events'] + b['stuck_events'], 'missing update')}, {plural(b['failed'], 'failed request')} and "
                    + (f"{plural(b['recovery_ticks'], 'second')} to recover." if b["recovery_ticks"] is not None else "no full recovery."))
    else:
        recs.append("Keep this configuration: no other combination of these protections did better in this scenario.")
    if m["lost_txns"]:
        recs.append(f"Reconcile {', '.join(m['lost_txns'][:6])}{' and others' if len(m['lost_txns']) > 6 else ''} by comparing "
                    "the producer’s records with its consumers.")
    if final["outbox"]:
        if has_broker:
            recs.append("Alert on the age of the oldest unsent outbox row. During an outage it is the first sign of trouble.")
    if final["idempotency"]:
        recs.append("Keep idempotency keys for longer than the longest possible retry or replay.")
    if has_broker and final["dlq"]:
        recs.append("Give the dead-letter queue an owner, an alert and a replay procedure.")

    what = dict(outage="went down", latency="became slow to answer", ack_loss="lost half its acknowledgements",
                partition="was cut off from the network", poison="could not process some messages", slow="lost most of its throughput")
    story = f"{names[fault.target]} {what[fault.type]} for {fault.duration} seconds. " if fault else "Nothing failed. "
    story += f"Clients sent {m['issued']} transactions: {m['ok']} succeeded and {m['failed']} failed. "
    story += f"{plural(m['dropped_messages'], 'network message was', 'network messages were')} lost along the way."
    return dict(verdict=verdict, story=story, findings=f, recommendations=recs, healthy=not problems, author="rules")

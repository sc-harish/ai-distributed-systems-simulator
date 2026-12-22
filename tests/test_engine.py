import pytest

from simulator.engine import run_headless
from simulator.models import Edge, Fault, Node, Patterns, Spec, SpecError, normalise

KINDS = dict(payment="service", kafka="broker", pg="database", stripe="external", ledger="service", mail="service")


def system(*faults, **patterns):
    return normalise(Spec(
        nodes=[Node(id=i, name=i, kind=k) for i, k in KINDS.items()],
        edges=[Edge(source="payment", target="stripe"), Edge(source="payment", target="pg"),
               Edge(source="payment", target="ledger", kind="event", via="kafka"),
               Edge(source="payment", target="mail", kind="event", via="kafka")],
        patterns=Patterns(**patterns), faults=list(faults)))


def result(type_, target, **patterns):
    return run_headless(system(Fault(type=type_, target=target), **patterns))[0]


def test_healthy_system_is_exactly_once():
    m = run_headless(system())[0]
    assert (m["ok"], m["failed"], m["duplicate_effects"], m["lost_events"]) == (30, 0, 0, 0) and m["converged"]


def test_runs_are_repeatable():
    s = system(Fault(type="outage", target="kafka"))
    assert run_headless(s) == run_headless(s)


def test_kafka_outage_without_protection_duplicates():
    assert result("outage", "kafka")["duplicate_effects"] > 0


def test_idempotency_alone_turns_duplicates_into_lost_events():
    m = result("outage", "kafka", idempotency=True)
    assert m["duplicate_effects"] == 0 and m["lost_events"] > 0 and not m["converged"]


def test_outbox_alone_loses_nothing_but_can_duplicate():
    m = result("outage", "kafka", outbox=True)
    assert m["lost_events"] == 0 and m["duplicate_effects"] > 0 and m["peak_outbox"] > 5


@pytest.mark.parametrize("type_", ["outage", "latency", "ack_loss", "partition", "poison", "slow"])
@pytest.mark.parametrize("target", ["kafka", "ledger", "payment", "stripe", "pg"])
def test_idempotency_and_outbox_never_corrupt_data(type_, target):
    m = result(type_, target, idempotency=True, outbox=True, dlq=True)
    assert m["duplicate_effects"] == 0 and m["lost_events"] == 0 and m["stuck_events"] == 0 and m["converged"]


def test_dlq_stops_poison_messages_blocking_the_queue():
    without, with_ = result("poison", "ledger"), result("poison", "ledger", dlq=True)
    assert with_["peak_dlq"] > 0 and with_["peak_backlog"] < without["peak_backlog"] and with_["converged"]


def test_circuit_breaker_costs_availability():
    on = result("outage", "pg", idempotency=True, outbox=True, circuit_breaker=True)
    off = result("outage", "pg", idempotency=True, outbox=True)
    assert on["failed"] > off["failed"]


def test_loops_are_removed_and_bad_targets_rejected():
    nodes = [Node(id="a", name="A", kind="service"), Node(id="b", name="B", kind="service")]
    s = normalise(Spec(nodes=nodes, edges=[Edge(source="a", target="b"), Edge(source="b", target="a")]))
    assert ("b", "a") not in {(e.source, e.target) for e in s.edges} and s.notes
    with pytest.raises(SpecError):
        normalise(Spec(nodes=nodes, edges=[], faults=[Fault(target="ghost")]))

import pytest

from simulator.models import SpecError, normalise
from simulator.parsing import parse


def read(text):
    s = normalise(parse(text))
    return s, {(e.source, e.target, e.via) for e in s.edges}, s.faults[0]


def test_headline_example():
    s, edges, f = read("Simulate what happens when Kafka becomes unavailable while my payment service is processing transactions.")
    assert (f.type, f.target) == ("outage", "kafka")
    assert ("payment", "ledger", "kafka") in edges
    assert next(n for n in s.nodes if n.id == "ledger").assumed and not next(n for n in s.nodes if n.id == "payment").assumed


def test_consumer_list_poison_and_dlq():
    s, edges, f = read("Order service publishes to RabbitMQ, consumed by inventory, shipping and email services. "
                       "The shipping service receives malformed messages. We have a dead-letter queue.")
    assert {("order", c, "rabbitmq") for c in ("inventory", "shipping", "email")} <= edges
    assert (f.type, f.target) == ("poison", "shipping") and s.patterns.dlq


def test_sync_calls_duration_and_negated_pattern():
    s, edges, f = read("Checkout service calls Stripe and writes to Postgres. Stripe is slow for 20 seconds. No idempotency.")
    assert {("checkout", "stripe", None), ("checkout", "postgres", None)} <= edges
    assert (f.type, f.target, f.duration) == ("latency", "stripe", 20) and not s.patterns.idempotency


def test_arrows_and_bare_names():
    _, edges, f = read("Client -> API gateway -> Order -> Kafka -> Billing, Warehouse. Billing crashes")
    assert {("api_gateway", "order", None), ("order", "billing", "kafka"), ("order", "warehouse", "kafka")} <= edges
    assert (f.type, f.target) == ("outage", "billing")


def test_consumer_owns_its_database_and_ack_loss():
    s, edges, f = read("Payment service publishes to SQS. Ledger service consumes from SQS and writes to DynamoDB. "
                       "Acks from the ledger service are lost. We use an outbox and idempotency keys")
    assert ("ledger", "dynamodb", None) in edges and (f.type, f.target) == ("ack_loss", "ledger")
    assert s.patterns.outbox and s.patterns.idempotency


def test_partition_between():
    assert read("network partition between the booking service and Redis")[2].target == "redis"


@pytest.mark.parametrize("text", ["", "hello world"])
def test_unusable_text_is_explained(text):
    with pytest.raises(SpecError):
        parse(text)

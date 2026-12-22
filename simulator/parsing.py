"""Rule-based architect: turns a plain-English description into a Spec without an LLM."""
import re
from typing import Dict, List, Optional, Tuple

from .models import Edge, Fault, Node, Patterns, Spec, SpecError

TECH = {
    "broker": ["kafka", "rabbitmq", "sqs", "sns", "kinesis", "pulsar", "nats", "redpanda", "activemq", "pub/sub",
               "pubsub", "eventbridge", "message broker", "message queue", "event bus", "service bus"],
    "database": ["postgresql", "postgres", "mysql", "mongodb", "mongo", "dynamodb", "cassandra", "cockroachdb",
                 "spanner", "aurora", "oracle", "sql server", "elasticsearch", "database"],
    "cache": ["redis", "memcached", "cache"],
    "external": ["stripe", "paypal", "adyen", "braintree", "twilio", "sendgrid", "payment gateway",
                 "payment provider", "bank api", "bank", "third-party api", "third party api", "external api"],
}
PRETTY = {"rabbitmq": "RabbitMQ", "sqs": "SQS", "sns": "SNS", "nats": "NATS", "postgresql": "PostgreSQL",
          "mysql": "MySQL", "mongodb": "MongoDB", "dynamodb": "DynamoDB", "paypal": "PayPal", "activemq": "ActiveMQ",
          "sendgrid": "SendGrid", "cockroachdb": "CockroachDB", "eventbridge": "EventBridge", "bank api": "Bank API"}
CONSUMERS = {"payment": ["Ledger", "Notification"], "order": ["Inventory", "Shipping"],
             "checkout": ["Fulfilment", "Notification"], "booking": ["Billing", "Notification"],
             "user": ["Email", "Analytics"], "inventory": ["Search", "Purchasing"]}
STOP = set("a an and the my our your their this that of to in on at by for from with when while if is are was be becomes "
           "then into via or so it its each every which what happens simulate has have calls call called uses use "
           "publishes publish consumes consume consumed reads read writes write sends send processing other another "
           "both all some new two three several different downstream upstream micro crash crashes slow after before as "
           "kafka consumer consumers does during between event events message messages one same first second".split())
FAULTS: List[Tuple[str, str]] = [
    ("ack_loss", r"(acks?|acknowledge?ments?|responses?|confirmations?)\b[^.]{0,30}\b(lost|dropped|missing|never arrive)"
                 r"|(lose|loses|losing|drop|drops|dropping)\s+(its\s+|the\s+)?(acks?|acknowledge?ments?|responses?)"),
    ("poison", r"poison|malformed|corrupt|invalid message|bad message|unparse?able|schema (change|mismatch)|deseriali"),
    ("partition", r"network partition|partitioned|unreachable|split.brain|loses? (network|connect)|isolated"),
    ("slow", r"\blag|falls? behind|overload|backlog|throttl|can(?:'|no)t keep up"),
    ("latency", r"\bslow|latency|tim(e|es|ing)[\s-]?out|high response time|delay|hangs?\b"),
    ("outage", r"unavailable|\bdown\b|outage|crash|fail|dies|offline|\bkill|restart|unhealthy|goes away|stops? working"),
]
ARROW = re.compile(r"\s*(?:->|→|=>|-->)\s*")


def slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


class Architect:
    def __init__(self, text: str):
        self.text = re.sub(r"[ \t]+", " ", text)
        self.low = self.text.lower()
        self.nodes: Dict[str, Node] = {}
        self.mentions: List[Tuple[int, int, str]] = []
        self.edges: List[Edge] = []
        self.producers: Dict[str, List[str]] = {}
        self.consumers: Dict[str, List[str]] = {}
        self.notes: List[str] = []

    def add(self, name: str, kind: str, assumed: bool = False) -> str:
        nid = slug(name)
        self.nodes.setdefault(nid, Node(id=nid, name=name, kind=kind, assumed=assumed))
        return nid

    def of(self, *kinds: str) -> List[str]:
        return [n.id for n in self.nodes.values() if n.kind in kinds]

    def find_components(self) -> None:
        taken: List[Tuple[int, int]] = []

        def claim(a: int, b: int, nid: str) -> None:
            if not any(a < y and x < b for x, y in taken):
                taken.append((a, b))
                self.mentions.append((a, b, nid))

        words = sorted(((w, k) for k, ws in TECH.items() for w in ws), key=lambda x: -len(x[0]))
        named_db = any(re.search(rf"\b{re.escape(w)}\b", self.low) for w in TECH["database"] if w != "database")
        for word, kind in words:
            for m in re.finditer(rf"(?<!\w){re.escape(word)}(?!\w)", self.low):
                if any(m.start() < y and x < m.end() for x, y in taken) or (word == "database" and named_db):
                    continue
                name = PRETTY.get(word, "Postgres" if word == "postgres" else word[0].upper() + word[1:])
                claim(m.start(), m.end(), self.add(name, kind))

        word = r"[a-z][a-z0-9]*"
        for m in re.finditer(rf"((?:{word}(?:\s*,\s*and\s+|\s*,\s*|\s+and\s+))*(?:{word}[ -])?{word})[ -]"
                             rf"(?:micro)?(services?|workers?|apis?|gateways?|processors?)\b", self.low):
            for part in re.finditer(r"[^,]+?(?=,|\band\b|$)", m.group(1)):
                tokens = [t for t in re.findall(word, part.group())]
                while tokens and tokens[0] in STOP:
                    tokens.pop(0)
                while any(t in STOP for t in tokens):
                    tokens = tokens[next(i for i, t in enumerate(tokens) if t in STOP) + 1:]
                if not tokens or any(t in ws for ws in TECH.values() for t in tokens):
                    continue
                name = " ".join(tokens[-2:]).capitalize()
                if name.lower() == "api":
                    continue
                if m.group(2).startswith("gateway"):
                    name += " gateway"
                start = m.start(1) + part.start() + part.group().find(tokens[-2:][0])
                claim(start, m.start(1) + part.end(), self.add(name, "service"))

        for clause in re.split(r"[.;\n]", self.text):
            if ARROW.search(clause):
                chain = []
                for segment in ARROW.split(clause):
                    group = []
                    for raw in re.split(r",|\band\b|\+", segment):
                        raw = re.sub(r"\b(the|my|our|services?|when|if|what|happens)\b", " ", raw, flags=re.I)
                        name = " ".join(raw.split()[-3:]).strip(" :()")
                        if not name:
                            continue
                        nid = slug(name)
                        hit = next((i for i in self.nodes if i == nid), None)
                        if nid in ("client", "user", "users", "browser", "customer"):
                            hit = self.add("Client", "client")
                        elif hit is None:
                            at = self.low.find(name.lower())
                            inner = next((i for a, b, i in self.mentions if at >= 0 and at <= a and b <= at + len(name)), None)
                            hit = inner or self.add(name[0].upper() + name[1:], "service")
                            if inner is None and at >= 0:
                                claim(at, at + len(name), hit)
                        group.append(hit)
                    if group:
                        chain.append(group)
                for left, right in zip(chain, chain[1:]):
                    for a in left:
                        for b in right:
                            self.link(a, b)
        for n in list(self.nodes.values()):  # later mentions often drop the word "service"
            for m in re.finditer(rf"(?<!\w){re.escape(n.name.lower())}(?!\w)", self.low):
                claim(m.start(), m.end(), n.id)
        self.mentions.sort()

    def link(self, a: str, b: str) -> None:
        ka, kb = self.nodes[a].kind, self.nodes[b].kind
        if kb == "broker":
            self.producers.setdefault(b, []).append(a)
        elif ka == "broker":
            self.consumers.setdefault(a, []).append(b)
        elif ka in ("service", "client"):
            self.edges.append(Edge(source=a, target=b))

    def read_relations(self) -> None:
        start = 0
        for clause in re.split(r"(?<=[.;\n])", self.low):
            end = start + len(clause)
            here = [m for m in self.mentions if start <= m[0] < end]
            if ARROW.search(clause) or len(here) < 2:
                start = end
                continue
            subject: List[str] = []
            for (a, b, x), (c, _, y) in zip(here, here[1:]):
                gap = self.low[b:c]
                kx, ky = self.nodes[x].kind, self.nodes[y].kind
                if kx == "service" and (not subject or not re.fullmatch(r"[\s,]*(and|service|services|\s|,)*", self.low[b:c])
                                        or ky == "service"):
                    if x not in subject:
                        subject = subject + [x] if re.fullmatch(r"[\s,]*(and\s*)?", gap) else [x]
                if kx == "broker" and ky == "service":
                    later = [m[2] for m in here if m[0] >= c and self.nodes[m[2]].kind == "service"]
                    if re.search(r"consum|read by|feed|deliver|subscri|to\s|handled|picked|which", gap):
                        self.consumers.setdefault(x, []).extend(later)
                elif ky == "broker" and kx == "service":
                    before = [m[2] for m in here if m[0] < c and self.nodes[m[2]].kind == "service"]
                    if re.search(r"consum|read|subscri|listen|from", gap):
                        self.consumers.setdefault(y, []).extend(s for s in before if s not in self.producers.get(y, []))
                    elif re.search(r"publish|produc|emit|send|writ|push|event|to|via|through|use", gap):
                        self.producers.setdefault(y, []).append(x)
                elif kx != "client" and ky in ("database", "cache", "external"):
                    owner = x if kx == "service" else next(
                        (m[2] for m in reversed(here) if m[0] < a and self.nodes[m[2]].kind == "service"), None)
                    if owner:
                        self.edges.append(Edge(source=owner, target=y))
                elif kx == ky == "service" and re.search(r"call|invoke|request|ask|depend|talk|use|then|quer", gap):
                    self.edges.append(Edge(source=x, target=y))
            start = end

    def fill_gaps(self) -> None:
        services = self.of("service")
        if not services:
            if not self.nodes:
                raise SpecError("I could not find any components. Name a service and what it depends on, e.g. "
                                "“payment service publishes to Kafka, consumed by ledger service”.")
            services = [self.add("Application", "service", True)]
            self.notes.append("No service was named, so I assumed one called Application.")
        for b in self.of("broker"):
            consumers = self.consumers.setdefault(b, [])
            if not self.producers.get(b):
                self.producers[b] = [next((s for s in services if s not in consumers), services[0])]
            if not [x for x in consumers if x not in self.producers[b]]:
                linked = {e.target for e in self.edges} | {e.source for e in self.edges}
                spare = [s for s in services if s not in self.producers[b] and s not in linked]
                if not spare:
                    key = next((k for k in CONSUMERS if k in self.producers[b][0]), "")
                    names = CONSUMERS.get(key, ["Projection", "Notification"])
                    spare = [self.add(n, "service", True) for n in names]
                    self.notes.append(f"No consumers were named, so I assumed {' and '.join(names)}.")
                self.consumers[b] = spare
        for b, producers in self.producers.items():
            for p in dict.fromkeys(producers):
                for q in dict.fromkeys(self.consumers.get(b, [])):
                    if p != q:
                        self.edges.append(Edge(source=p, target=q, kind="event", via=b))
        targets = {e.target for e in self.edges}
        entry = next((s for s in services if s not in targets), services[0])
        owner = next((s for s in services if "gateway" not in s), entry)  # gateways rarely own data
        for d in self.of("database", "cache", "external"):
            if d not in targets:
                self.edges.append(Edge(source=owner, target=d))
        loose = [s for s in services if s != entry and not any(s in (e.source, e.target) for e in self.edges)]
        for s in loose:
            self.edges.append(Edge(source=entry, target=s))
            self.notes.append(f"No link to {self.nodes[s].name} was described, so I assumed {self.nodes[entry].name} calls it.")
        if "payment" in entry and not self.of("external") and len(self.nodes) < 9:
            self.edges.append(Edge(source=entry, target=self.add("Card processor", "external", True)))
            self.notes.append("Assumed the payment service charges a third-party card processor.")
        if not self.of("database") and len(self.nodes) < 9:
            db = self.add(f"{self.nodes[owner].name} DB", "database", True)
            self.edges.append(Edge(source=owner, target=db))
            self.notes.append(f"Assumed {self.nodes[owner].name} stores its data in a database.")

    def find_fault(self) -> Fault:
        best: Optional[Tuple[str, str]] = None
        for kind, pattern in FAULTS:
            for m in re.finditer(pattern, self.low):
                begin = max(self.low.rfind(ch, 0, m.start()) for ch in ".;\n")
                before = [x for x in self.mentions if begin < x[0] < m.start()]
                after = [x for x in self.mentions if x[0] >= m.start()]
                pair = re.match(r"[^.;\n]*\bbetween\b", self.low[m.start():]) and after[:2]
                if pair:  # "between X and Y": cut off the dependency rather than the service using it
                    best = (kind, next((x[2] for x in pair if self.nodes[x[2]].kind != "service"), pair[-1][2]))
                    break
                if before or after:
                    best = (kind, (before[-1] if before else after[0])[2])
                    break
            if best:
                break
        if best is None:
            pick = (self.of("broker") + self.of("external") + self.of("database") + self.of("service"))[0]
            best = ("outage", pick)
            self.notes.append(f"No failure was described, so I took {self.nodes[pick].name} down.")
        kind, target = best
        if kind == "latency" and self.nodes[target].kind == "service":
            kind = "slow"
        d = re.search(r"for (?:about )?(\d+)\s*(s\b|sec|tick|min)", self.low)
        duration = int(d.group(1)) * (60 if d and d.group(2) == "min" else 1) if d else 16
        if duration > 40:
            self.notes.append("Failure shortened to 40 seconds, the longest the simulator runs.")
        return Fault(type=kind, target=target, duration=max(1, min(duration, 40)))

    def find_patterns(self) -> Patterns:
        def has(pattern: str) -> bool:
            m = re.search(pattern, self.low)
            return bool(m) and not re.search(r"\b(no|not|without|lacks?|missing|don'?t|doesn'?t|isn'?t|never)\b[^.,;]{0,25}$",
                                             self.low[:m.start()])
        retries = re.search(r"(\d)\s+retries|retr(?:y|ies)\s+(\d)\s+times", self.low)
        return Patterns(idempotency=has(r"idempot|dedup"), outbox=has(r"outbox"), dlq=has(r"dead.?letter|\bdlq"),
                        circuit_breaker=has(r"circuit.?breaker"),
                        max_retries=min(8, int(next(g for g in retries.groups() if g))) if retries else 2)


def parse(text: str) -> Spec:
    if not text.strip():
        raise SpecError("Describe a system and a failure first.")
    a = Architect(text)
    a.find_components()
    a.read_relations()
    a.fill_gaps()
    title = f"{a.nodes[a.find_fault().target].name} failure"
    a.notes = list(dict.fromkeys(a.notes))
    fault = a.find_fault()
    return Spec(title=title, nodes=list(a.nodes.values()), edges=a.edges, patterns=a.find_patterns(), faults=[fault],
                notes=list(dict.fromkeys(a.notes)))

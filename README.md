# AI Distributed Systems Simulator

Describe a distributed system and a failure in plain English. A team of LangGraph agents plays it out, one simulated
second at a time, and reports on duplication, retries, idempotency, the transactional outbox, dead-letter queues,
eventual consistency and recovery.

![Kafka is down: the payment service keeps retrying, publishes are lost and duplicates build up](docs/screenshots/simulation.png)

## Screenshots

These are from the built-in rules, without Claude. The first four show the same run: "Simulate what happens when Kafka
becomes unavailable while my payment service is processing transactions."

**The report** explains what happened for each concept, using measured numbers.

![Report: 74 effects were applied more than once, with a finding for each of seven concepts](docs/screenshots/report.png)

**The timeline and agent log** show the backlog building after the outage, and what each agent decided.

![Chart of out-of-sync transactions, broker backlog and outbox depth beside the agent log](docs/screenshots/timeline.png)

**The what-if table** replays the same failure with other protections.

![Table comparing duplicates, missing updates, failures and recovery time for six setups](docs/screenshots/what-if.png)

**Dark mode**, showing a database outage with the circuit breaker open.

![Booking service with its circuit open while Postgres is down](docs/screenshots/dark-circuit-breaker.png)

## Run

Needs Python 3.9 or later.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m simulator.server
```

Open http://localhost:8000 (set `PORT` to change it). Tests: `.venv/bin/pip install -r requirements-dev.txt`, then
`.venv/bin/python -m pytest`.

## Claude or built-in rules

Without credentials everything works using built-in rules. To have Claude reason for the agents, sign in and restart:

```bash
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
```

| Agent | With Claude | With rules |
|---|---|---|
| Architect | Understands free-form descriptions | Recognises common technologies and phrasings |
| Service agents | Choose how to react to a failing dependency | Fixed policy |
| Analyst | Explains the measured results | Templated findings |

If a call fails, the rest of that run uses rules and the page says so. The default model is `claude-opus-5-6`
(override with `SIMULATOR_MODEL`), which requires 30-day data retention. Server-side refusal fallback is on.
`SIMULATOR_LLM=off` disables Claude. Opening the page never calls Claude; pressing a run button does.

## How it works

```
architect -> coordinator -> client / service / broker / resource agents (parallel, via Send) -> coordinator -> ...
                        \-> explorer (what-if runs) -> analyst -> report
```

- The **coordinator** owns the clock, the injected failure and the network. It delivers messages and drops those that
  touch a dead component.
- Each **agent** sees only its own state and inbox. Duplicates, lost events and backlogs emerge from the messages.
- The **explorer** replays the same failure with other protections, so advice is based on measured runs. It always uses
  the built-in decision rules, so its rows can differ slightly from a run where Claude made the decisions.
- Numbers always come from `engine.py`, which is deterministic. Claude never supplies them, though its prose quotes them.

| File | Role |
|---|---|
| `simulator/graph.py` | LangGraph state, nodes and routing |
| `simulator/engine.py` | Message-passing rules for every kind of component |
| `simulator/brain.py` | Prompts and structured Claude calls |
| `simulator/parsing.py` | Rule-based description parser |
| `simulator/report.py` | What-if runs, findings and advice |
| `simulator/server.py`, `simulator/static/` | API (server-sent events) and page |

## Limits of the model

Load is 30 transactions, one per second. Retries, timeouts and capacities are simplified; brokers have one partition per
consumer, and no producer-side deduplication. Loops between services are cut. Use it to compare designs, not to predict
production figures.

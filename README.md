# Distributed Tracing Infrastructure at Scale: Companion Code

Runnable code for the book [*Distributed Tracing Infrastructure at Scale: Billion-Span Pipelines in Real-Time*](https://www.manning.com/books/distributed-tracing-infrastructure-at-scale?utm_source=sarkar&utm_medium=affiliate&utm_campaign=book_sarkar3&a_aid=sarkar&a_bid=d32077e9&chan=mm_email&utm_campaign=61639187-book_sarkar3&utm_source=signature) (Manning). Each folder is one
chapter you can start on its own, with its own `README.md` and a "verify it
works" walkthrough.

| Folder | Chapter | What runs | What you'll do |
|--------|---------|-----------|----------------|
| `chapter-02/` | Instrumenting a service | A small Flask app, the OpenTelemetry SDK, a Collector, Jaeger | Send your first traces and look at them in Jaeger |
| `chapter-03/` | Collection tiers | Agent, gateway and consumer Collectors, Kubernetes manifests | Route every span of a trace to the same gateway, then push the tiers with traffic spikes, backpressure and a failed gateway |
| `chapter-04/` | Ingestion and buffering | A Collector gateway, a 3-broker Kafka cluster, Jaeger | Buffer traces in Kafka, stop a broker, and check the traces still arrive |
| `chapter-05/` | Trace assembly | Kafka, a Flink job, ClickHouse, Jaeger | Rebuild whole traces from loose spans, once when you query and once as they stream in, and compare |
| `chapter-07/` | Trace storage | ClickHouse, Grafana Tempo, Kafka, SeaweedFS | Store the same traces two ways side by side, then try compression, moving old data to cheap storage, and keeping tenants apart |
| `chapter-08/` | Query patterns | ClickHouse | Sample ten million generated requests and see which query still gets the true count |
| `chapter-09/` | Trace-driven insights | A Collector, Prometheus, ClickHouse, Loki | Count errors before and after sampling and watch the rates drift, group similar errors, and move between a trace, its logs and its metrics |
| `chapter-10/` | Extracting metrics from traces | Collectors, a Flink job, ClickHouse | Count a known number of requests in four places to see which counts are right, and watch one extra label multiply your metric series |

## Running a chapter

Each chapter is independent:

```bash
cd chapter-04
docker compose up -d
```

Follow that chapter's README for the verification walkthrough, then tear the
stack down when you're finished:

```bash
docker compose down -v
```

## Requirements

- Docker + Docker Compose
- Python 3.12 (for the app and benchmark scripts)
- Chapter 3 additionally uses [kind](https://kind.sigs.k8s.io/) for the Kubernetes path

## Verifying

Want to check that a stack works? Start it, then run its test:

```bash
cd chapter-04
docker compose up -d
bash tests/test_stack.sh
```

Each check prints `PASS` when it holds, and the script stops at the first
one that doesn't. Each chapter checks the thing that chapter teaches:

| Chapter | What the test checks |
|---------|----------------------|
| 2 | The services are up, and a trace reaches Jaeger |
| 3 | The collection tier works, read from its Prometheus metrics |
| 4 | A trace reaches Jaeger, even with one Kafka broker down |
| 5 | Spans come back together as whole traces in ClickHouse |
| 7 | A trace round-trips by ID, and one tenant can't read another's spans |
| 8 | The weighted query gets the right answer and the unweighted one doesn't |
| 9 | Span metrics before and after the sampler disagree, and one trace ID links a trace, a log line and a metric |
| 10 | Each place that counts calls is checked against a workload of known size |

Chapter 9 has a second script, `tests/test_correlation.sh`, that follows one
request across the trace, the log and the metric.

If a stack won't start, see [`setup/README.md`](setup/README.md) for memory
and ports, and [`troubleshooting.md`](troubleshooting.md) for common fixes.

import json
import sys
import threading
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import policy_agent  # noqa: E402
import stand_in_model  # noqa: E402
from opentelemetry.instrumentation.openai_v2 import OpenAIInstrumentor  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402
from opentelemetry.trace import SpanKind  # noqa: E402

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
CALLER_SPAN = "00f067aa0ba902b7"


def _serve(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_port}"


@pytest.fixture
def policy(monkeypatch):
    monkeypatch.setenv("OTEL_SEMCONV_STABILITY_OPT_IN", "gen_ai_latest_experimental")
    stand_in, stand_in_url = _serve(stand_in_model.Handler)
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    policy_agent.setup(provider, stand_in_url)
    server, url = _serve(policy_agent.Handler)
    yield url, exporter
    server.shutdown()
    stand_in.shutdown()
    OpenAIInstrumentor().uninstrument()


def test_policy_agent_answers_under_a_server_span_that_continues_the_callers_trace(policy):
    url, exporter = policy
    request = urllib.request.Request(
        url + "/invoke",
        data=json.dumps({"question": "q"}).encode(),
        headers={"traceparent": f"00-{TRACE_ID}-{CALLER_SPAN}-01", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request) as response:
        assert json.loads(response.read())["answer"]
    spans = {s.name: s for s in exporter.get_finished_spans()}
    server = spans["POST /invoke"]
    assert server.kind == SpanKind.SERVER
    assert f"{server.context.trace_id:032x}" == TRACE_ID
    assert f"{server.parent.span_id:016x}" == CALLER_SPAN
    own = spans["invoke_agent policy-agent"]
    assert own.kind == SpanKind.INTERNAL and own.parent.span_id == server.context.span_id
    chat = next(s for s in spans.values() if s.attributes.get("gen_ai.operation.name") == "chat")
    assert chat.kind == SpanKind.CLIENT and chat.parent.span_id == own.context.span_id

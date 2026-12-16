"""A second AI agent that another agent hands work to over HTTP.

Chapter 9 runs it as its own service, policy-agent, so a hand-off from
support-agent crosses a process boundary. The GenAI conventions define no
server-side agent span, so the request arrives as an ordinary HTTP SERVER span,
and the agent's own work sits under it as an in-process invoke_agent span.
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from openai import OpenAI
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.openai_v2 import OpenAIInstrumentor
from opentelemetry.propagate import extract
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.util.genai.handler import TelemetryHandler

AGENT_NAME = "policy-agent"
MODEL = "stand-in-1"
ROUTE = "/invoke"

TRACER = None
HANDLER = None
CLIENT = None


def setup(tracer_provider, stand_in_url):
    global TRACER, HANDLER, CLIENT
    OpenAIInstrumentor().instrument(tracer_provider=tracer_provider)
    TRACER = tracer_provider.get_tracer(AGENT_NAME)
    HANDLER = TelemetryHandler(tracer_provider=tracer_provider)
    CLIENT = OpenAI(base_url=f"{stand_in_url}/v1", api_key="stand-in", max_retries=0)


def answer(question, mode):
    with HANDLER.invoke_local_agent(request_model=MODEL, agent_name=AGENT_NAME):
        response = CLIENT.chat.completions.create(
            model=MODEL,
            messages=[{"role": "user", "content": question}],
            extra_headers={"X-Run-Mode": mode, "X-Model-Calls": "1"},
        )
    return response.choices[0].message.content


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send(self, status, payload):
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path != ROUTE:
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")
        with TRACER.start_as_current_span(
            f"POST {ROUTE}", context=extract(self.headers), kind=SpanKind.SERVER
        ) as span:
            span.set_attribute("http.request.method", "POST")
            span.set_attribute("http.route", ROUTE)
            try:
                text = answer(body.get("question", ""), self.headers.get("X-Run-Mode", "short"))
                status, payload = 200, {"answer": text}
            except Exception as err:
                span.set_status(Status(StatusCode.ERROR))
                status, payload = 502, {"error": str(err)}
            span.set_attribute("http.response.status_code", status)
        self._send(status, payload)

    def log_message(self, fmt, *args):
        sys.stderr.write("policy-agent: " + fmt % args + "\n")


def main():
    os.environ.setdefault("OTEL_SEMCONV_STABILITY_OPT_IN", "gen_ai_latest_experimental")
    provider = TracerProvider(resource=Resource.create({}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    setup(provider, os.environ.get("STAND_IN_URL", "http://stand-in-model:8000"))
    port = int(os.environ.get("POLICY_AGENT_PORT", 8001))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    sys.exit(main())

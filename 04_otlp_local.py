"""The same fixed pipeline, now through the real OTLP/HTTP exporter that SigNoz ingests.

To keep this runnable offline, a tiny local receiver plays SigNoz's /v1/traces endpoint and decodes what arrives.
For SigNoz Cloud you set two environment variables instead of starting the receiver (see the README).
"""
import os
import threading
from concurrent.futures import ProcessPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer

from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from common import setup

PORT = 4318
RECEIVED = []


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        req = ExportTraceServiceRequest()
        req.ParseFromString(body)
        for rs in req.resource_spans:
            service = next(a.value.string_value for a in rs.resource.attributes if a.key == "service.name")
            for ss in rs.scope_spans:
                for s in ss.spans:
                    RECEIVED.append((s.name, service, s.trace_id.hex()[:8], s.span_id.hex()[:6],
                                     s.parent_span_id.hex()[:6] or "------"))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def worker_setup():
    os.environ.setdefault("OTEL_EXPORTER_OTLP_ENDPOINT", f"http://localhost:{PORT}")
    provider = setup(BatchSpanProcessor(OTLPSpanExporter()))
    from multiprocessing import util
    util.Finalize(provider, provider.shutdown, exitpriority=10)  # flush before the worker exits


def resize(job):
    carrier, name = job
    with trace.get_tracer("worker").start_as_current_span(f"resize {name}", context=propagate.extract(carrier)):
        return name.upper()


if __name__ == "__main__":
    server = HTTPServer(("localhost", PORT), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = f"http://localhost:{PORT}"
    provider = setup(BatchSpanProcessor(OTLPSpanExporter()))
    with trace.get_tracer("api").start_as_current_span("POST /upload"):
        carrier = {}
        propagate.inject(carrier)
        with ProcessPoolExecutor(max_workers=2, initializer=worker_setup) as pool:
            print(list(pool.map(resize, [(carrier, "a.png"), (carrier, "b.png")])), flush=True)
    provider.shutdown()  # flush the parent's own span
    server.shutdown()

    print(f"receiver got {len(RECEIVED)} spans:")
    for name, service, trace_id, span_id, parent in sorted(RECEIVED, key=lambda r: r[4] != "------"):
        print(f"  {name:<14} service={service} trace={trace_id} span={span_id} parent={parent}")
    print("one trace:", len({r[2] for r in RECEIVED}) == 1)

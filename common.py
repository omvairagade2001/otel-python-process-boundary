"""Shared bits for the examples: a tracer setup and a tiny exporter that prints one line per span.

The print exporter stands in for SigNoz's OTLP endpoint so every example runs offline.
Example 04 swaps it for the real OTLP exporter.
"""
import os

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult


def short(n, width):
    return format(n, f"0{width}x")[:6]


class PrintExporter(SpanExporter):
    """Prints: span name, process id, trace id, span id, parent span id."""

    def export(self, spans):
        for s in spans:
            parent = short(s.parent.span_id, 16) if s.parent else "------"
            print(f"{s.name:<16} pid={os.getpid():<6} trace={short(s.context.trace_id, 32)} "
                  f"span={short(s.context.span_id, 16)} parent={parent}", flush=True)
        return SpanExportResult.SUCCESS


def setup(processor=None):
    """One TracerProvider for the current process. Call it in the parent AND in every worker."""
    provider = TracerProvider(resource=Resource.create({"service.name": "image-api"}))
    provider.add_span_processor(processor or SimpleSpanProcessor(PrintExporter()))
    trace.set_tracer_provider(provider)
    return provider

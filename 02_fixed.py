"""The fix: carry the trace context across the process boundary in a plain dict."""
from concurrent.futures import ProcessPoolExecutor

from opentelemetry import propagate, trace

from common import setup


def resize(job):
    carrier, name = job
    ctx = propagate.extract(carrier)  # rebuild the request's context from the dict
    with trace.get_tracer("worker").start_as_current_span(f"resize {name}", context=ctx):
        return name.upper()


if __name__ == "__main__":
    setup()
    with trace.get_tracer("api").start_as_current_span("POST /upload"):
        carrier = {}
        propagate.inject(carrier)  # W3C traceparent, a plain picklable dict
        print("carrier:", carrier, flush=True)
        with ProcessPoolExecutor(max_workers=2, initializer=setup) as pool:
            print(list(pool.map(resize, [(carrier, "a.png"), (carrier, "b.png")])), flush=True)

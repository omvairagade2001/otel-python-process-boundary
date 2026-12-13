"""The problem: worker spans start a NEW trace, so the slow part vanishes from the request's waterfall."""
from concurrent.futures import ProcessPoolExecutor

from opentelemetry import trace

from common import setup


def resize(name):
    # The worker has its own tracer provider (from the initializer) but an EMPTY context.
    with trace.get_tracer("worker").start_as_current_span(f"resize {name}"):
        return name.upper()


if __name__ == "__main__":
    setup()
    with trace.get_tracer("api").start_as_current_span("POST /upload"):
        with ProcessPoolExecutor(max_workers=2, initializer=setup) as pool:
            print(list(pool.map(resize, ["a.png", "b.png"])), flush=True)

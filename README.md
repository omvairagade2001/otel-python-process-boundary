# Tracing Python work across processes with OpenTelemetry

Python services hand CPU-heavy work to `ProcessPoolExecutor` or `multiprocessing`, and that is exactly where traces break. The request span shows up, the slow part does not, and nobody can tell why the endpoint takes 900 ms.

This tutorial fixes it in four small, runnable steps:

1. See the break: worker spans start a brand-new trace.
2. Carry the context across the boundary with `propagate.inject` and `propagate.extract`.
3. Stop losing spans when a worker exits (the `os._exit` trap on Linux).
4. Send the joined trace over OTLP, the protocol SigNoz and other backends ingest.

Every script in this repo was run, and the output below is pasted from the real run (Windows 10, Python 3.12.10, `opentelemetry-sdk` 1.46.1, 13 Dec 2026). Nothing needs an account or a collector: a print exporter and a tiny local OTLP receiver stand in for the backend.

```
pip install -r requirements.txt
python 01_broken.py
python 02_fixed.py
python 03_flush.py atexit
python 03_flush.py finalize
python 04_otlp_local.py
```

---

## 1. Your Python trace stops where the real work starts

A request comes in, your API hands the heavy part (say, resizing an image) to a process pool, and the response leaves later. In the trace view, that request is one long span with nothing inside it. The resize work *was* traced, but it landed in a different trace with no parent, so it sits in the list as an orphan.

[`01_broken.py`](01_broken.py) does exactly what most first attempts do. Every worker gets its own tracer provider through the executor's `initializer`, so worker spans are recorded. But nothing tells the worker which request it is working for:

```python
def resize(name):
    with trace.get_tracer("worker").start_as_current_span(f"resize {name}"):
        return name.upper()

with trace.get_tracer("api").start_as_current_span("POST /upload"):
    with ProcessPoolExecutor(max_workers=2, initializer=setup) as pool:
        print(list(pool.map(resize, ["a.png", "b.png"])))
```

The real output. Each line is one span: name, process id, the first characters of the trace id, the span id, and the parent span id:

```text
resize a.png     pid=15880  trace=97f77f span=f555f6 parent=------
resize b.png     pid=15880  trace=9ef88b span=76c6ca parent=------
['A.PNG', 'B.PNG']
POST /upload     pid=5140   trace=a87971 span=74e6f5 parent=------
```

Three spans, three different trace ids, no parents. In a tracing UI that is three unrelated traces, and the request's waterfall is empty.

**Why it happens.** OpenTelemetry keeps the current span in a *context* that lives inside one process (a `contextvars` value). A worker process starts with an empty context, so its first span begins a fresh trace. Nothing in memory crosses a process boundary unless you send it.

## 2. Carrying context across the boundary: inject and extract

So send it. The same propagation that carries a trace across an HTTP call works here too; only the carrier changes. Instead of HTTP headers, use a plain dict.

* `propagate.inject(carrier)` writes the current context into the dict as a W3C `traceparent` string.
* The dict is ordinary data, so it pickles and rides along with the task.
* In the worker, `propagate.extract(carrier)` rebuilds the context, and the worker span is started *with* that context, so it becomes a child of the request span.

[`02_fixed.py`](02_fixed.py):

```python
def resize(job):
    carrier, name = job
    ctx = propagate.extract(carrier)  # rebuild the request's context from the dict
    with trace.get_tracer("worker").start_as_current_span(f"resize {name}", context=ctx):
        return name.upper()

with trace.get_tracer("api").start_as_current_span("POST /upload"):
    carrier = {}
    propagate.inject(carrier)  # W3C traceparent, a plain picklable dict
    with ProcessPoolExecutor(max_workers=2, initializer=setup) as pool:
        print(list(pool.map(resize, [(carrier, "a.png"), (carrier, "b.png")])))
```

Real output:

```text
carrier: {'traceparent': '00-c470bf17ff9eed2d75bf7e914ddcef30-1818e7e2657ac8ba-03'}
resize a.png     pid=15816  trace=c470bf span=dd59b5 parent=1818e7
resize b.png     pid=15816  trace=c470bf span=45d388 parent=1818e7
['A.PNG', 'B.PNG']
POST /upload     pid=4632   trace=c470bf span=1818e7 parent=------
```

One trace id for all three spans, and both worker spans have `POST /upload` (`1818e7`) as their parent. Read the `traceparent` and you can see why: `00` is the version, then the 32-character trace id, then the parent span id (`1818e7e2657ac8ba`, the request span), then the flags.

Three details that matter in real code:

* **Pass the carrier, not a span or a context object.** Spans and contexts hold locks and references that do not pickle. A dict of strings always does.
* **One tracer provider per worker.** The provider, its span processor and its exporter threads belong to one process. The `initializer` argument of `ProcessPoolExecutor` (and of `multiprocessing.Pool`) runs once in every worker, which is the right place to build it. SigNoz's own Python docs make the same point for Celery's prefork workers: the SDK is not fork-safe, so initialize it in each worker process.
* **Baggage rides along too.** The default propagator also injects W3C `baggage`, so values like a tenant id survive the hop without extra code.

## 3. Don't lose spans at exit: BatchSpanProcessor and the os._exit trap

The examples so far use `SimpleSpanProcessor`, which exports every span the moment it ends. That is fine for a demo and too slow for production, where you use `BatchSpanProcessor`: it buffers spans and sends them in batches from a background thread.

Buffers have to be flushed. The SDK registers an `atexit` handler that shuts the provider down and flushes the buffer when the process exits normally. And here is the trap: **on Linux, a forked multiprocessing worker never exits normally.** CPython's `Lib/multiprocessing/popen_fork.py` runs the worker and then calls `os._exit(code)`, which ends the process without running `atexit` handlers. Whatever spans were still in the buffer are gone.

What multiprocessing *does* run before `os._exit` is its own exit path, `multiprocessing.util._exit_function()`, which calls every callback registered with `multiprocessing.util.Finalize` (with an exit priority of 0 or more). So that is where the flush belongs.

[`03_flush.py`](03_flush.py) reproduces the forked exit path on any OS: the child runs three spans through a `BatchSpanProcessor` (5-second batch delay), runs multiprocessing's exit path, then calls `os._exit` itself.

```python
def child(mode):
    provider = setup(BatchSpanProcessor(PrintExporter(), schedule_delay_millis=5000))
    if mode == "finalize":
        util.Finalize(provider, provider.shutdown, exitpriority=10)
    for i in range(3):
        with trace.get_tracer("worker").start_as_current_span(f"job {i}"):
            pass
```

Real output, relying on `atexit` alone:

```text
mode=atexit: child exit code 0
```

Zero spans. The child succeeded, and all three spans died in the buffer.

With the `Finalize` callback:

```text
job 0            pid=17064  trace=9e6bd4 span=acbeb9 parent=------
job 1            pid=17064  trace=6e1196 span=af0ae5 parent=------
job 2            pid=17064  trace=8fa3f7 span=92174f parent=------
mode=finalize: child exit code 0
```

All three exported. (They have no parent here because this script tests flushing only; combine it with step 2 in real code, as step 4 does.)

So the worker initializer becomes:

```python
def worker_setup():
    provider = setup(BatchSpanProcessor(OTLPSpanExporter()))
    util.Finalize(provider, provider.shutdown, exitpriority=10)  # flush before the worker exits
```

Two more ways spans get lost, so you can rule them out quickly:

* **Workers that are killed**, not ended (`SIGKILL`, a pool's `terminate()`, a container OOM kill). No exit code runs at all. If those tasks matter, call `trace.get_tracer_provider().force_flush()` at the end of each task and accept the cost.
* **A parent that exits first.** The parent's own `POST /upload` span sits in the parent's buffer too. Shut the parent's provider down (or let its `atexit` run, which it does in a normal script exit).

## 4. Sending it over OTLP to SigNoz

The only change for a real backend is the exporter. [`04_otlp_local.py`](04_otlp_local.py) runs the fixed pipeline from step 2 with the flush from step 3, through the real `OTLPSpanExporter` (OTLP over HTTP/protobuf). So that it runs offline, a small HTTP server plays the backend's `/v1/traces` endpoint and decodes each request with the official OTLP protobuf classes.

Real output:

```text
['A.PNG', 'B.PNG']
receiver got 3 spans:
  POST /upload   service=image-api trace=8881887f span=89e71c parent=------
  resize a.png   service=image-api trace=8881887f span=9f5ab7 parent=89e71c
  resize b.png   service=image-api trace=8881887f span=721e64 parent=89e71c
one trace: True
```

Three spans arrived over the wire as one trace, worker spans under the request span, all from the `image-api` service. That is exactly the shape a tracing UI draws as one waterfall: `POST /upload` on top with the two `resize` spans nested under it.

For SigNoz Cloud, delete the local receiver and point the exporter at your ingestion endpoint with two environment variables, as SigNoz's Python docs show:

```
OTEL_EXPORTER_OTLP_ENDPOINT=https://ingest.<region>.signoz.cloud:443
OTEL_EXPORTER_OTLP_HEADERS=signoz-ingestion-key=<your-ingestion-key>
```

For a self-hosted SigNoz, use your collector's address (OTLP/HTTP listens on port 4318 by default). Because the workers inherit the environment, the same two variables configure the parent and every worker. Then open the service in SigNoz's Traces view, filter by `service.name = image-api`, and the request shows its worker spans nested beneath it.

> Honest scope: the run above used the local receiver, not a SigNoz account. The exporter, the protocol and the payload are the same ones a SigNoz endpoint receives; only the address and the ingestion-key header differ.

## Checklist for multiprocessing, Celery prefork and Gunicorn workers

* **Build the tracer provider inside each worker**, never in the parent before forking: `initializer=` for pools, `worker_process_init` for Celery, `post_fork` for Gunicorn.
* **Inject a carrier dict when you submit work, extract it in the worker**, and start the worker span with `context=`. Celery's OpenTelemetry instrumentation does this for you on task messages; plain pools need it by hand.
* **Register the flush with `multiprocessing.util.Finalize`**, not just `atexit`, wherever workers may be forked.
* **Use `BatchSpanProcessor` in production**, and `force_flush()` per task only for workers that can be killed.
* **Give every process the same `service.name`** (or a deliberate worker name) so the trace view groups them.
* **Check the result, not the setup**: one trace id across parent and workers, worker spans parented to the request span. The print exporter in [`common.py`](common.py) is a few lines that check it before you touch a backend.

## Files

| File | What it shows |
|---|---|
| `common.py` | Tracer setup per process, and a print exporter that shows trace and parent ids |
| `01_broken.py` | Worker spans start new traces |
| `02_fixed.py` | Context carried in a dict: one trace |
| `03_flush.py` | Spans lost on `os._exit`, kept with `multiprocessing.util.Finalize` |
| `04_otlp_local.py` | The full fix over the real OTLP exporter, checked by a local receiver |

Written by Om Vairagade. MIT licence.

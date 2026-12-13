"""Lost spans at exit: BatchSpanProcessor buffers spans, and a worker that ends with os._exit() never flushes them.

On Linux the 'fork' start method ends every worker with os._exit() (CPython Lib/multiprocessing/popen_fork.py),
which skips atexit handlers, including the one the SDK registers to flush. This script reproduces that exit path
on any OS by ending the child with os._exit() itself, then shows the fix: multiprocessing.util.Finalize, which
multiprocessing runs inside the child BEFORE os._exit().

usage: python 03_flush.py atexit | finalize
"""
import multiprocessing as mp
import os
import sys
from multiprocessing import util

from opentelemetry import trace
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from common import PrintExporter, setup


def child(mode):
    provider = setup(BatchSpanProcessor(PrintExporter(), schedule_delay_millis=5000))
    if mode == "finalize":
        # Runs in multiprocessing's own exit path, before os._exit(): every buffered span is exported.
        util.Finalize(provider, provider.shutdown, exitpriority=10)
    for i in range(3):
        with trace.get_tracer("worker").start_as_current_span(f"job {i}"):
            pass


def run_like_fork(mode):
    """What a forked worker does: run the target, then os._exit() (popen_fork.py line 'os._exit(code)')."""
    code = 1
    try:
        child(mode)
        util._exit_function()  # multiprocessing's exit path (it runs Finalize callbacks)
        code = 0
    finally:
        os._exit(code)  # atexit handlers do NOT run past this line


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "atexit"
    p = mp.Process(target=run_like_fork, args=(mode,))
    p.start()
    p.join()
    print(f"mode={mode}: child exit code {p.exitcode}", flush=True)

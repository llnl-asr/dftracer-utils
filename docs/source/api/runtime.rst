:description: Reference for the Python Runtime and TaskHandle: a thread pool that runs coroutines and Python callables over the C++ executor.

Runtime Module
==============

The ``Runtime`` is a handle to the process runtime, the one thread pool that
every part of the library runs on. It runs coroutines and Python callables
over the C++ ``Executor`` without task-graph overhead. Making a ``Runtime``
configures the process runtime in place; it runs until the process exits.

Runtime Class
-------------

Type relationships
------------------

How the runtime types relate:

.. mermaid:: /_generated/py_runtime.mmd

.. autoclass:: dftracer.utils.runtime.Runtime(threads: int = 0, io_threads: int = 0, python_threads: int = 0)
   :members:
   :undoc-members:
   :show-inheritance:
   :special-members: __enter__, __exit__

``threads`` sets the C++ compute pool, up or down, while work runs.
``io_threads`` grows the pool dedicated to blocking I/O tasks.
``python_threads`` sizes this handle's Python ``ThreadPoolExecutor``.
That executor runs Python callables submitted to ``submit()``.
The default is ``min(32, threads)``.
``0`` keeps the current count of the process runtime, which a new runtime
sizes from the host.

TaskHandle Class
----------------

.. autoclass:: dftracer.utils.runtime.TaskHandle
   :members:
   :undoc-members:
   :show-inheritance:

Module-level Functions
----------------------

.. autofunction:: dftracer.utils.runtime.get_default_runtime

.. autofunction:: dftracer.utils.runtime.peek_default_runtime

Worker Processes
----------------

Several worker processes on one host split it with these (see
:doc:`../environment`).

.. autofunction:: dftracer.utils.runtime.worker_share

.. autofunction:: dftracer.utils.runtime.apply_worker_share

.. autoclass:: dftracer.utils.runtime.WorkerShare
   :members:

Memory Advice
-------------

Check a footprint before a run (see :doc:`../guides/runtime/memory-budget`).

.. autofunction:: dftracer.utils.runtime.memory_budget_advice

.. autoclass:: dftracer.utils.runtime.MemoryBudgetAdvice
   :members:

Submitting Tasks
----------------

``submit()`` is always async and returns a ``TaskHandle`` immediately.
Use ``.get()`` to block and retrieve the result, or ``.wait()`` to block
without a return value.

.. code-block:: python

   import dftracer.utils as dft

   rt = dft.runtime.Runtime(threads=8, io_threads=4)

   # Submit a Python callable
   h = rt.submit(lambda x, y: x + y, 3, 4)
   result = h.get()  # blocks, returns 7

   # Fire multiple tasks
   handles = [rt.submit(process, f) for f in files]
   rt.wait_all()  # blocks until all complete

   # Check results
   for h in handles:
       print(h.name, h.get())

A ``Runtime`` is also a context manager, with a separate pool for Python
callables:

.. code-block:: python

   from dftracer.utils.runtime import Runtime

   with Runtime(threads=8, python_threads=4) as rt:
       h1 = rt.submit(process_file, "trace1.pfw.gz")
       h2 = rt.submit(process_file, "trace2.pfw.gz")
       rt.wait_all()
       result = h1.get()  # blocks until h1 completes

Native Async Handles
~~~~~~~~~~~~~~~~~~~~

``Indexer.build_async()`` and ``LazyFrame.collect_async(batch_size=0)`` start
the same work as ``build()`` and ``collect()`` on the native pool and return a
``TaskHandle`` at once. The task owns copies of its inputs, so the handle
needs nothing else.

.. code-block:: python

   import dftracer.utils as dft

   indexer = dft.index.Indexer("traces/")
   building = indexer.build_async()    # returns at once
   frame = lazy_frame.collect_async()  # a TaskHandle[DataFrame]
   print(building.done())              # False until the build ends
   building.get()                      # the IndexStatus build() returns, or its error
   df = frame.get()                    # the DataFrame collect() returns

``get()`` and ``wait()`` release the GIL while they block, so other Python
threads keep running. A second ``get()`` returns the same result, or raises
the same error again.
A handle that is dropped before its task ends is safe: the task finishes and
its result is discarded.
``Runtime.submit()`` also accepts a native handle and wraps it.

A handle also works with ``asyncio`` and ``uvloop``.
``await handle`` does not block the loop, and cancelling the awaiting task asks
the native task to stop. A loop that closes first drops the result.
``add_done_callback(fn)`` calls ``fn(handle)`` once when the task ends, or at
once if it has ended.
The call runs on the pool worker that finished the task, which takes the GIL
for it, so a slow callback holds that worker.
An exception of ``fn`` is reported as unraisable.
``cancel()`` asks the task to stop.

.. code-block:: python

   import asyncio

   async def main():
       a, b = await asyncio.gather(lf_a.collect_async(), lf_b.collect_async())

   asyncio.run(main())

Task Naming
~~~~~~~~~~~

``submit()`` takes only the callable and its positional/keyword arguments;
there is no ``name`` parameter. The task name is derived automatically from
the callable's qualified name plus, when available, its definition's source
location (``file:line``):

.. code-block:: python

   def my_function(): ...
   rt.submit(my_function)           # name = "my_function (script.py:1)"

   class Pipeline:
       def run(self): ...
   p = Pipeline()
   rt.submit(p.run)                 # name = "Pipeline.run (script.py:5)"

   rt.submit(lambda: None)          # name = "<lambda> (script.py:8)"

Composing Tasks
~~~~~~~~~~~~~~~

Tasks can be composed by passing resolved values or handles:

.. code-block:: python

   # Pattern 1: resolve value, pass to next task
   def compose(filename):
       h1 = rt.submit(index, filename)
       result = h1.get()                    # blocks for index result
       h2 = rt.submit(process, result)      # uses resolved value
       return h2.get()

   h = rt.submit(compose, "trace.pfw.gz")
   print(h.get())

   # Pattern 2: pass handle directly (utility unwraps internally)
   def compose(filename):
       h1 = rt.submit(index, filename)
       h2 = rt.submit(process, h1)          # process calls h1.get()
       return h2.get()

Error Handling
--------------

Per-task errors are propagated via ``.get()`` and ``.wait()``:

.. code-block:: python

   h = rt.submit(failing_function)
   try:
       h.get()
   except ValueError as e:
       print(f"Task failed: {e}")

Batch error handling with ``wait_all()``:

.. code-block:: python

   # Default: wait_all() does NOT raise on errors
   rt.submit(failing_function)
   rt.wait_all()

   # Check failures
   for h in rt.get_failed():
       print(f"{h.name} failed: {h.exception}")

   # Strict mode: raise after all tasks complete
   rt.wait_all(raise_on_error=True)  # RuntimeError: 1 task(s) failed: ...

``wait_all(raise_on_error=True)`` raises a summary ``RuntimeError``, while each
individual failure (``h.exception``, and what ``.get()`` re-raises) is the
task's original typed exception, either ``DFTUtilsError`` or a subclass such as
``DFTUtilsIOError``. See :doc:`errors`.

Error callbacks for async notification:

.. code-block:: python

   rt.set_error_callback(lambda h, e: print(f"FAILED {h.name}: {e}"))
   rt.submit(failing_function)
   rt.wait_all()

Progress Tracking
-----------------

``get_progress()`` returns a dict with:

.. code-block:: python

   {
       "total": 10,
       "completed": 8,
       "running": 2,
       "queued": 0,
       "failed": 0,
       "workers": [
           {"id": 0, "idle": False, "task": "iter_lines", "queue_depth": 0},
           {"id": 1, "idle": True, "task": "", "queue_depth": 0},
       ],
       "tasks": [
           {"name": "iter_lines", "state": "completed",
            "execution_duration_ms": 12.3, "queued_duration_ms": 0.1,
            "progress_pct": 100.0},  # and more keys
       ],
       "errors": [],
   }

Dask Integration
----------------

For ``dask.distributed``, use ``DFTracerUtilsDaskWorkerPlugin`` to create
a per-worker Runtime:

.. code-block:: python

   from dask.distributed import Client
   from dftracer.utils.dask import DFTracerUtilsDaskWorkerPlugin

   client = Client("scheduler:8786")
   client.register_plugin(DFTracerUtilsDaskWorkerPlugin(threads=48))

Dask is an optional dependency, so the plugin module is only importable
when ``dask.distributed`` is installed.
For a distributed index build and ``DaskTraceViewer``, see
:doc:`../guides/scale/distributed-index`.

Logging
-------

Control the native C++ logger from Python. These are process-global.

.. code-block:: python

   from dftracer.utils.runtime import set_log_level, get_log_level, set_log_color

   set_log_level("debug")   # trace | debug | info | warn | error | off
   set_log_color("never")   # auto | always | never
   level = get_log_level()  # current level as a string

.. autofunction:: dftracer.utils.runtime.set_log_level

.. autofunction:: dftracer.utils.runtime.get_log_level

.. autofunction:: dftracer.utils.runtime.set_log_color

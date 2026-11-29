:description: Write a small reusable async transform and compose it with stages in C++, as a typed job over dftu.svc.task in a plugin, or as a Python op.

Author a job
=====================

.. admonition:: Goal
   :class: goal

   Write a small, reusable async transform and pipe it with others: inside the
   core library (a C++ stage), in a plugin (a job over ``dftu.svc.task``), or in
   Python (``@jit.op``). The stage model is the one :doc:`../../concepts/compose`
   explains; read that first for why it looks like this.

In the core library: a stage
-----------------------------

A stage is a small type with an ``Input``, an ``Output``, a name and a const ``run``.
There is no base class and no registration.
Join stages and wrap them with the ``|`` adaptors of ``dftracer/utils/coro/stage.h``:

.. code-block:: cpp

   #include <dftracer/utils/coro/stage.h>
   namespace coro = dftracer::utils::coro;

   struct Doubler {
       using Input = int;
       using Output = int;
       static constexpr const char* NAME = "doubler";
       coro::CoroTask<int> run(int x) const { co_return x * 2; }
   };

   auto pipeline = Doubler{}
                   | coro::then([](int x) { return x + 10; })
                   | coro::named("scale")
                   | coro::timeout(std::chrono::seconds(5));

   int result = co_await pipeline.run(5);            // 20

A callable works as the next step of ``then``, so a small step needs no type.
``then`` also takes a ``CoroTask`` or an ``AsyncGenerator`` on its left, to run a step on one value or on each item of a stream.

Use ``coro::when_all`` to run two things at once and ``coro::when_any`` to race them.
See :doc:`../../concepts/compose` for every adaptor, ``either`` and ``erase``.

In a plugin: a job over ``dftu.svc.task``
------------------------------------------

A job is a typed recipe, an input value in and an output value out. A task is
one run of a job. The plugin builds jobs through the task service
(``dftu.svc.task``, ``abi/task.h``):

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Call
     - What it does
   * - ``job``
     - Makes a leaf.
   * - ``then``
     - Pipes two jobs.
       The output type and size of the first must match the input of the second, else ``DFTU_E_INVALID``.
   * - ``all``
     - Runs several jobs on the same input and concatenates their outputs.
   * - ``any``
     - Races jobs and takes the first to finish.
   * - ``map``
     - Runs one body per item with a ceiling on how many run at once.

A ``sleep`` job beside the others under ``any`` is a deadline.
It fails with ``DFTU_E_TIMEOUT``.
The first error in ``all`` or ``map`` cancels the rest.
A leaf polls to stop early with ``dftu_check(ctx)`` in C or ``h.check()`` in the SDK.
``h.check()`` returns a ``dstd::Result<void>`` carrying a cancelled error once the call
was cancelled.

The C++ SDK (``dftracer/utils/plugins/plugin/job.h``) types this layer, so a
mismatched pipe does not compile. Values must be trivially copyable, since they
cross the ABI as bytes. Each call returns a ``dstd::Result``, so a ``Task``
awaits it: a refused call ends the ``Task`` with its error:

.. code-block:: cpp

   #include <dftracer/utils/plugins/plugin.h>
   using namespace dftracer::utils::plugins;

   Task scale(Host h, std::int64_t* result) {
       auto twice = co_await make_job<std::int64_t, std::int64_t>(
           h, [](std::int64_t x) { return x * 2; });
       auto plus10 = co_await make_job<std::int64_t, std::int64_t>(
           h, [](std::int64_t x) { return x + 10; });
       auto both = co_await (twice | plus10);
       std::int64_t in = 5, out = 0;
       co_await run(both, in, out);   // out == 20
       *result = out;
   }

``when_all(a, b)`` and ``when_any(a, b)`` build the fan-out and the race. A
leaf takes ``JobWhere::Blocking`` as its ``where`` when it blocks, so its worker
gives back its run permit while it runs. ``Host::spawn`` is the short form of a
leaf with no input and no output.

A host-provided utility is a named op instead: run it through
``DFTU_SVC_OPS`` (``Host::run_op("dftu.hash.fnv1a", {column})``) on a column the
plugin already holds. See :doc:`plugin-basics` for the plugin lifecycle.

In Python: ``@jit.op``
------------------------

``jit.op`` (``dftracer.utils.jit``) turns a single-argument, single-expression
Python function into the ``In -> Out`` job leaf. The body must be one ``return`` of arithmetic on the
argument; anything else raises :exc:`~dftracer.utils.jit.JitOpError` at decoration time.

.. code-block:: python

   from dftracer.utils import jit

   @jit.op
   def double(x: jit.i64) -> jit.i64:
       return x * 2

   @jit.op
   def plus10(x: jit.i64) -> jit.i64:
       return x + 10

   pipeline = double | plus10       # i64 -> i64; a mismatched pipe raises JitOpError
   result = pipeline(5)             # 20

Calling a piped op JIT-compiles it and runs it on a standalone task host
(no plugin, no scan needed). This is useful for testing the op's logic in isolation.
The same op referenced from inside a ``@jit.each_event`` body is inlined into
the compiled plugin as a static C function instead, with no host round-trip;
see :doc:`jit-plugins` for that authoring surface.

Applied to a whole column (``double(series)``), a ``@jit.op`` is lowered to
the engine's expression IR rather than called per element.
2M values run
in a third of a second, where the per-element path through the host took
hours.
``jit.can_fuse(op)`` says which path a call will take.
A body the IR cannot express keeps the per-element path.

In Python: ``@jit.series``, a column op from an expression
-------------------------------------------------------------

For a reusable **column** op there is no compile step at all.
``@jit.series``
takes a function whose body builds a column expression from its arguments.
The expression DSL is in :doc:`../../api/columnar`.
It has arithmetic, comparisons, ``clip`` / ``cast`` / ``fillna`` and the prims.
``@jit.series`` registers the function as an engine op under
``<module>.<name>``, next to the built-ins:

.. code-block:: python

   from dftracer.utils import jit
   from dftracer.utils.jit import ops

   @jit.series(module="stats")
   def weighted(dur, w):
       return dur * w + 1

   weighted(dur, w)                  # runs through the Expr evaluator, fused
   ops.run("stats.weighted", dur, w) # the same op by registry name
   dur.ops.stats.weighted(w)         # or as a Series method
   ops.info("stats.weighted")        # {"kind": "series", "arity": 2, ...}

The module prefix defaults to the defining module (``module=`` chooses
it); a bare name or the ``dftu.`` namespace is refused, the same rule a C
plugin's ``register_op`` enforces. Once registered, the op is reachable
from every surface that reads the registry: ``ops.run`` from Python,
``dftu_op_run`` from C, a plugin's ``Host::run_op``, and a ``LazyFrame``
plan.

See also
--------

- :doc:`../../concepts/compose` for the stage contract and the full adaptor
  set (``then``, ``recover``, ``named``, ``timeout``, ``limit``, ``maybe``).
- :doc:`plugin-basics` for the plugin lifecycle (``step``/``merge``/``finalize``)
  a job runs inside.
- :doc:`jit-plugins` for ``@jit.plugin`` and ``@jit.each_event``, the Python
  plugin-authoring surface ``@jit.op`` complements.
- :doc:`inter-plugin-comms` for the ports model when two plugins need to
  share a value, a different problem from composing one job with another.

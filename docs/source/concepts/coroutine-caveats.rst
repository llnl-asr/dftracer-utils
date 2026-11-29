:description: Coroutine lifetime rules and compiler bugs the async core works around, and the deliberate patterns you must not simplify away.

Coroutine caveats
=================

The async core of dftracer-utils is built on C++20 coroutines: ``CoroTask``,
channels, ``when_all`` / ``when_any``, and the ``coro::Scope`` runtime. Coroutines
are what make the runtime and the plugin engine read like
straight-line code while running concurrently. They also come with lifetime
rules and compiler bugs that are easy to trip over and hard to debug, because
the failures are silent memory corruption rather than clean errors.

This page explains those traps and the patterns the codebase uses to avoid them.
It is written for anyone about to touch the ``coro`` code, or wondering why
some of it looks the way it does.

Why some of this code looks unusual
-----------------------------------

Read the coroutine-adjacent code and you will find patterns that look like they
are asking to be "cleaned up":

- Heavy locals wrapped in ``std::make_unique`` for no obvious reason.
- Lambda bodies extracted into free ``static`` functions that are called once.
- ``shared_ptr`` arguments ``.reset()`` halfway through a function.
- Raw pointers threaded into child coroutines.
- Version-guarded shapes that keep coroutine frames small on older compilers.

None of that is carelessness, and it is not the house style leaking.
**Each of those shapes is a deliberate mitigation.**
It guards against a coroutine lifetime rule or a known compiler bug.
Simplifying them back to the "obvious" version reintroduces a crash that is intermittent, compiler-specific, and painful to bisect.
Examples are a segfault that moves when you add a local, or a double-free that only appears at ``-O2`` on one GCC version.
So before you flatten one of these patterns, check whether it is load-bearing.
The sections below are the map.

The rest of this page is the reasoning behind those patterns.

Dangling references
-------------------

When a coroutine suspends, its stack frame is gone. A reference parameter or a
reference-semantic type (``string_view``, ``span``) that points at caller-owned
memory dangles after the first suspension point. The first suspension point
is ``initial_suspend``, which runs *before* the body. With lazy coroutines
(``suspend_always`` at ``initial_suspend``), a reference parameter is never safe
unless the caller provably outlives the coroutine.

.. code-block:: cpp

   // DANGEROUS: data may dangle after the first co_await.
   CoroTask<void> process(const std::string& data) {
       co_await something();
       use(data);                      // undefined behavior
   }

The mitigation is to **pass by value** (move large objects in), so the parameter
lives in the coroutine frame:

.. code-block:: cpp

   CoroTask<void> process(std::string data) {          // copied into the frame
       co_await something();
       use(data);                                       // safe
   }

For read-only data shared across parallel children, use a **structural lifetime
guarantee**. The parent's frame outlives the children, so a raw pointer is
sound:

.. code-block:: cpp

   CoroTask<void> parent() {
       auto lookup = build_map();                       // on the parent frame
       co_await when_all(child(&lookup), child(&lookup));
       // lookup is destroyed here, after all children complete
   }

This is why child coroutines in the codebase often take raw pointers into
parent-owned state rather than references or copies: it is the documented,
lowest-cost way to share immutable data across a fan-out.

Lambda coroutines
-----------------

When a lambda is itself a coroutine, its closure object (holding the captures) is
**separate** from the coroutine frame; the frame only references the closure.
Destroy the closure and every capture dangles, even while the coroutine runs.
This is the "Lambda Coroutine Fiasco," and ``CppCoreGuidelines`` CP.51 states it
plainly: *do not use capturing lambdas that are coroutines.*

A named coroutine function copies its parameters into the frame and has no such
split. So the codebase's rule is: **anything non-trivial is a named function**,
and a lambda passed to ``scope.spawn`` stays trivial, just calling the named
coroutine:

.. code-block:: cpp

   // The heavy work is a named function with its own frame.
   static CoroTask<void> process_group(Params params) {
       auto result = co_await heavy_operation();
       result.merge_maps();
       co_return;
   }

   // The spawned lambda is trivial: it only forwards.
   scope.spawn([params]() -> CoroTask<void> {
       co_await process_group(params);
   });

GCC frame corruption
--------------------

GCC's coroutine frontend (versions 12-13 especially) has miscalculated the frame layout for locals, causing silent memory corruption.
Examples:

- A segfault in ``std::_Hash_bytes`` reading an ``unordered_map`` key.
- A crash in ``shared_ptr::_M_release`` during coroutine destruction.
- A bug that appears or vanishes when you add or remove a single local.
- A ``SIGILL`` (illegal instruction).

For ``if (co_await try_collect_bootstrap(...))``, GCC 12.1 on x86_64 compiled a path into a trap (``ud2``).
So the first ``dftracer_view`` aggregate of a file died, while GCC 12.3 on aarch64 ran the same code.
Naming the awaited result first (``const bool served = co_await
...; if (served)``) removed the trap.
The codebase hit these bugs in ``scope.spawn`` and bootstrap paths, which is the origin of several of the patterns above.

What triggers it: non-trivial types (containers with destructors) on the frame,
many locals alive across ``co_await``, lambda coroutines with many captures, and
heavy by-value parameters. What helps, and what you will see in the code:

- **Extract lambda bodies into named functions** (a different frame layout).
- **Heap-allocate heavy locals** (``std::make_unique``) so they are a pointer on
  the frame, not an inline object.
- **Pass heavy data as shared_ptr** rather than by value, and ``.reset()``
  it early once the needed data has been extracted, to shrink the live frame.
- **Keep frames small** and scope locals tightly so fewer of them are alive
  across a suspension point.

Consolidating can beat splitting. The usual advice is "split large coroutines,"
but more intermediate coroutines means more frames that can be corrupted. In the
worst spots, collapsing a chain of nested helper coroutines into a single
pipeline coroutine (with one minimal public entry point that just moves its
arguments and returns) was the fix. Which approach wins is code-dependent; the
guiding metric is *fewer live non-trivial locals across suspension points.*

Lambda temporaries in a co_await
--------------------------------

GCC 12.1 destroys a lambda temporary twice when the lambda captures by value and
is written inside a ``co_await`` expression. The captures are freed early, then
freed again, which shows as a heap-use-after-free in ASan and as invalid reads in
Valgrind. GCC 13 does not do this. A prvalue object, a named object and a named
lambda are each destroyed once.

So a lambda inside a ``co_await`` expression may capture only ``&``, ``&name`` or
``this``. Any other capture goes into a named lambda that is awaited after it:

.. code-block:: cpp

   // Wrong: the by-value capture is destroyed twice on GCC 12.1.
   co_await coro::with_scope([files](coro::Scope& scope) -> CoroTask<void> { ... });

   // Right: the lambda is a named local.
   auto run_scope = [files](coro::Scope& scope) -> CoroTask<void> { ... };
   co_await coro::with_scope(run_scope);

The bodies of lambdas inside the expression are not part of it, and a
``co_await`` in such a body is checked as its own expression. The ``coro_lambdas``
ctest (``cmake/scripts/check_coro_lambdas.cmake``) fails on every violation under
``src/``, ``include/``, ``tests/`` and ``benchmarks/``, and ``coro_lambdas_self``
checks the check against the cases in ``tests/cmake/coro_lambdas/``.

A braced temporary that is an argument inside a ``co_await`` expression is
destroyed twice in the same way. With a type that owns memory, such as a struct
that holds a string, the second destructor frees the memory again, and the
coroutine crashes or hangs later. Name the value, or name the whole operation:

.. code-block:: cpp

   // Wrong: the Person temporary is destroyed twice on GCC 12.1.
   auto got = co_await group.all_gather_object(Person{"x", 1}, PersonCodec{});

   // Right: the operation is a named local, and the await holds no temporary.
   auto op = group.all_gather_object(Person{"x", 1}, PersonCodec{});
   auto got = co_await op;

The ``coro_temp_args`` ctest (``cmake/scripts/check_coro_temp_args.cmake``) fails
on a braced temporary that starts an argument inside a ``co_await`` expression,
under the same four folders, and ``coro_temp_args_self`` checks it against the
cases in ``tests/cmake/coro_temp_args/``.

Symmetric transfer and the stack
--------------------------------

Returning a coroutine handle from ``await_suspend`` (symmetric transfer) keeps
the stack flat only when the compiler makes the resume a tail call. GCC does
that only with sibling-call optimization, which ``-O0``, ``-Og`` and ``-O1``
leave off (GCC 11 to 15, bug 100897).
Without it, each awaited task that ends at once adds stack frames.
A loop of such awaits overflows the 8 MiB thread stack.
A spilling join in a GCC Debug build did that after about 50,000 frames.

So ``CoroTask``, ``AsyncGenerator::next()`` and ``YieldCheckAwaitable`` do not return a handle to continue.
The awaiter resumes the child on its own stack and returns ``bool``.

The final suspend of the child (or its ``co_yield``) and the awaiter both exchange the promise's ``handoff_`` flag.
The second to arrive continues the awaiter:

- When the child ended at once, the awaiter continues by not suspending.
- When the child suspended first, the child continues by resuming the awaiter.

Do not change these back to ``return handle``.
``tests/coro/test_async_generator.cpp`` awaits a million tasks that end at once to catch it.

Thread safety
-------------

After ``await_suspend`` publishes the coroutine handle to another thread, the
coroutine may be resumed and destroyed **before** ``await_suspend`` returns. Any
access to awaiter members or coroutine state after publishing is a data race.
The rules the codebase follows:

- After publishing the handle, treat ``*this`` as already destroyed.
- Use release/acquire ordering across the suspend/resume boundary.
- Do not hold a lock across a ``co_await`` (CP.52); keep the mutex outside the
  frame and reach it through a pointer.

Frame allocation
----------------

Every coroutine call heap-allocates a frame (promise, parameter copies, locals
that span suspend points, bookkeeping). The Heap Allocation eLision Optimization
(HALO) can put that frame on the caller's stack, but in practice it rarely fires
- it needs the ramp function inlined, the same translation unit, and bounded
wrapper code. Treat a coroutine call as an allocation in hot paths, which is
another reason the code prefers a few larger coroutines over many tiny ones.

Frames of ``CoroTask``, ``AsyncGenerator`` and the ``when_all`` wrapper come
from the page heap. A frame is counted in the memory pool that is
current at the call that creates the coroutine, the task's pool, and goes
back to that pool when the frame is destroyed. A frame is freed, not recycled,
so AddressSanitizer and Valgrind see a use of a destroyed frame.

With ``DFTRACER_UTILS_MEMORY_DEBUG=1``, a destroyed frame is filled with a
poison pattern and its memory is not given to any other allocation until the
task's pool closes or the process exits. Resuming a destroyed frame, or
reading through it, then finds the pattern and crashes at the cause instead
of running on stale bytes. The pool counts the retained frame until then, and
the debug mode holds at most 16 Mi retained frames.

Join and cancel rules
---------------------

Two rules keep a child coroutine from outliving the frame that it points into:

#. **A scope is joined.** A ``coro::Scope`` that spawned and is destroyed
   without ``co_await scope.join()`` calls ``std::terminate``.
   ``coro::with_scope`` joins also when its body ends with an error, so use it in
   code that can fail between a spawn and the join.
   A scope that lives across many calls (such as the gzip line writer's) is a member of its owner, and the owner joins it before it closes.
#. **``when_any`` waits for its losers.** It cancels the losers and awaits them
   before it returns, so no loser outlives the parent. The cancel token is
   cooperative: ``when_any`` returns as late as the slowest loser takes to see
   the token, so a loser checks the token at each ``co_await`` it has.

Practical rules for this codebase
---------------------------------

#. Pass coroutine parameters **by value** (move large objects in); never by
   reference to caller-owned memory.
#. Use **named functions**, not lambda coroutines, for anything non-trivial.
#. Keep frames small, with few non-trivial locals alive across ``co_await``.
#. Name an awaited result before you test it.
   Build arguments of an awaited call as named locals, not inside the ``co_await``.
   GCC 12 destroys such temporaries twice and has trapped on an awaited call in a condition.
#. **Heap-allocate** large containers that must live on a frame.
#. For read-only data shared across parallel coroutines, rely on **structural
   lifetime** (parent outlives children) with raw pointers.
#. Do not hold locks across suspension points; keep the mutex outside the frame.
#. Test on more than one compiler. GCC and Clang have different bug profiles.
#. Keep the clang-tidy coroutine checks on
   (``cppcoreguidelines-avoid-capturing-lambda-coroutines``,
   ``-avoid-reference-coroutine-parameters``, ``-no-suspend-with-lock``).

Compiler support
----------------

.. list-table::
   :header-rows: 1
   :widths: 20 20 20 40

   * - Compiler
     - Minimum
     - Recommended
     - Notes
   * - GCC
     - 12
     - 14+
     - 12-13 have frame-layout bugs; the mitigations above target them.
   * - Clang
     - 14
     - 17+
     - Thread-safety miscompiles in earlier versions.
   * - MSVC
     - 14.34
     - Latest
     - Most mature implementation.

References
----------

The mitigations above come from hard-won community experience. The most useful
starting points:

- Seastar, `Lambda Coroutine Fiasco <https://github.com/scylladb/seastar/blob/master/doc/lambda-coroutine-fiasco.md>`_
- Arthur O'Dwyer, `C++2a Coroutines and dangling references <https://quuxplusone.github.io/blog/2019/07/10/ways-to-get-dangling-references-with-coroutines/>`_
- Lewis Baker, `Understanding Symmetric Transfer <https://lewissbaker.github.io/2020/05/11/understanding_symmetric_transfer>`_
- CppCon 2023, Francesco Zoffoli, `Problems and Solutions Using Coroutines in a Modern Codebase <https://isocpp.org/blog/2023/09/cppcon-2023-problems-and-solutions-using-coroutines-in-a-modern-codebase-fr>`_
- CppCoreGuidelines `CP.51 <https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines#rcoro-capture>`_ / `CP.52 <https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines#rcoro-locks>`_ / `CP.53 <https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines#rcoro-reference-parameters>`_
- GCC bugs `102217 <https://gcc.gnu.org/bugzilla/show_bug.cgi?id=102217>`_ (ternary ``co_await`` double-free), `104177 <https://gcc.gnu.org/bugzilla/show_bug.cgi?id=104177>`_ (frame alignment), `100897 <https://gcc.gnu.org/bugzilla/show_bug.cgi?id=100897>`_ (symmetric transfer)

:description: The DFTUtilsError exception hierarchy that dftracer.utils raises.

Errors
======

Every failure of the native engine raises ``DFTUtilsError`` or one of its
subclasses, so ``except DFTUtilsError`` catches them all. ``DFTUtilsError``
derives from ``RuntimeError``. A task handle re-raises the original typed error
(see :doc:`runtime`).

Catch by category. A missing file raises ``DFTUtilsIOError``, and any other
library error falls through to ``DFTUtilsError``:

.. code-block:: python

   from dftracer.utils.errors import DFTUtilsError, DFTUtilsIOError
   from dftracer.utils.trace import TraceViewer

   try:
       TraceViewer(["missing.pfw.gz"]).agg("count").collect()
   except DFTUtilsIOError as e:
       print(f"I/O failed: {e}")
   except DFTUtilsError as e:
       # Catches any other library error (parse, query, indexer, ...)
       print(f"dftracer error: {e}")

``DFTUtilsValueError`` also derives ``ValueError``, so ``except ValueError``
catches it. ``DFTUtilsNotFoundError`` also derives ``KeyError`` (its ``str`` is
the plain message), so an unknown column name on an eager or a lazy op is
caught by either. ``DFTUtilsBusyError``, for a lock that others hold for too
long, also derives ``TimeoutError``. See :doc:`../cpp_api/runtime` for the underlying C++ model.

.. autoexception:: dftracer.utils.errors.DFTUtilsError

.. autoexception:: dftracer.utils.errors.DFTUtilsValueError

.. autoexception:: dftracer.utils.errors.DFTUtilsTranspileError

.. autoexception:: dftracer.utils.errors.DFTUtilsNotFoundError

.. autoexception:: dftracer.utils.errors.DFTUtilsBusyError

.. autoexception:: dftracer.utils.errors.DFTUtilsIOError

.. autoexception:: dftracer.utils.errors.DFTUtilsParseError

.. autoexception:: dftracer.utils.errors.DFTUtilsCompressionError

.. autoexception:: dftracer.utils.errors.DFTUtilsDuqlError

.. autoexception:: dftracer.utils.errors.DFTUtilsReaderError

.. autoexception:: dftracer.utils.errors.DFTUtilsIndexerError

.. autoexception:: dftracer.utils.errors.DFTUtilsPipelineError

.. autoexception:: dftracer.utils.errors.DFTUtilsAggregationError

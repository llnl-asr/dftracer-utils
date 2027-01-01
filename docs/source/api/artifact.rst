:description: Reference for Artifact: named tables, notes and blobs in one .dfa file, saved and read from Python.

Artifact
========

An ``Artifact`` is one ``.dfa`` file that holds the results of an analysis by name: tables, text notes and blobs such as images.
:doc:`/guides/data/artifacts` shows how to save, read and share one, also from many processes.

.. code-block:: python

   from dftracer.utils import Artifact

   run = Artifact("run1.dfa")
   run.save("why", "Rank 7 was slow")
   run.read_text("why")

A missing file or item raises ``DFTUtilsNotFoundError`` and a lock that others
hold for too long ``DFTUtilsBusyError`` (see :doc:`errors`).

.. autoclass:: dftracer.utils.Artifact
   :members:
   :inherited-members:

   .. The index would take each plain ``list`` type for this method (see conf.py).

   .. automethod:: list
      :no-index:

.. autoclass:: dftracer.utils.ArtifactBatch
   :members:
   :inherited-members:

.. autoclass:: dftracer.utils.ArtifactItem

.. autoclass:: dftracer.utils.ArtifactReport
   :members: ok

See also
--------

- :ref:`cli-artifact` for the same work from the shell.
- :doc:`table` for a typed text file of one table that ``zcat`` and ``jq`` read.
- :doc:`store` for the key-value store under the index.

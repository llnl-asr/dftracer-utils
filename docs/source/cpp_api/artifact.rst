:description: Reference for the C++ artifact file: File, Writer, compact and verify for the .dfa format with named tables, notes and blobs.

Artifact file
=============

.. seealso::

   :doc:`../guides/data/artifacts` for how to use artifact files.

The ``.dfa`` artifact file in ``dftracer::utils::artifact`` keeps named tables, notes and blobs in one file:

- ``File`` opens a file and reads its items.
- ``Writer`` adds and removes items in one commit.
- ``compact`` writes the file again without unused bytes.
- ``verify`` checks each item and reports damage.

.. include:: /cpp_api/_generated/artifact.rst.inc

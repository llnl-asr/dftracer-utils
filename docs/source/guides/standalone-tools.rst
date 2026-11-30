:description: Command-line tools and building blocks to compress, split, replay and convert traces and to read JSON and YAML.

Tools
=====

Command-line tools and building blocks to compress, split, replay and convert
traces and to read JSON and YAML.

.. grid:: 1 1 2 2
   :gutter: 3

   .. grid-item-card:: Compress and split traces
      :link: io/compression
      :link-type: doc

      Write multi-member gzip or split a trace into chunks.

   .. grid-item-card:: Read and write JSON and YAML
      :link: io/formats
      :link-type: doc

      Stream large files in batches, edit records and write them back.

   .. grid-item-card:: Simulate and replay a workload
      :link: tools/dlio-config
      :link-type: doc

      Fit timing distributions into a DLIO config, or re-run the recorded I/O.

   .. grid-item-card:: Distributions from genesis
      :link: tools/genesis-gen-dist
      :link-type: doc

      Turn genesis sweeps into per-call-path distributions.

   .. grid-item-card:: Control log output
      :link: tools/logging
      :link-type: doc

      Set the log level and color from Python, the CLI or C++.

For every flag of every tool, see :doc:`../cli`.

.. toctree::
   :hidden:

   io/compression
   io/formats
   tools/dlio-config
   tools/genesis-gen-dist
   tools/logging

API Reference
=============

Reference for the importable Python API, generated from the NumPy-style
docstrings.

iceberg-ops is alpha software: until 1.0, any release may change these
APIs. The schema-migration modules are the core of the project. The
data migrator and the Apache Polaris policy executor are experimental,
and the maintenance helpers are basic and frozen in scope; their pages
say what each one does not cover.

Schema migrations
-----------------

.. toctree::
   :maxdepth: 2

   migration
   runner
   results
   history
   drift
   scaffolding
   autogen
   cli

Core helpers
------------

.. toctree::
   :maxdepth: 2

   catalog
   schema
   types
   utils

Experimental
------------

.. toctree::
   :maxdepth: 2

   data_migration
   maintenance
   polaris

Testing
-------

.. toctree::
   :maxdepth: 2

   testing

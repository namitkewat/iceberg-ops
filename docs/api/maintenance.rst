Maintenance
===========

.. note::

   **Basic.** These are basic helpers for self-managed tables.
   Compaction works on local (``file://``) table locations and,
   through the table's file IO, on object storage (tested against the
   S3 API); orphan cleanup supports local locations only. Delete files
   and v3 deletion vectors are out of scope. Like the rest of the
   Alpha API, the helpers may change in any release before 1.0. See
   :doc:`/maintenance` for the known limitations.

Storage maintenance operations for Iceberg tables. Only needed when
your catalog does not provide managed maintenance. The package
re-exports its public functions and result dataclasses from the four
submodules below; tests and downstream code can import the names from
either the package
(``from iceberg_ops.maintenance import compact_small_files_streaming``)
or the submodule -- both bindings refer to the same object.

Package
-------

.. automodule:: iceberg_ops.maintenance
   :no-members:

Compaction
----------

.. automodule:: iceberg_ops.maintenance.compaction
   :members:
   :undoc-members:

Snapshot Expiry
---------------

.. automodule:: iceberg_ops.maintenance.snapshots
   :members:
   :undoc-members:

Orphan Cleanup
--------------

.. automodule:: iceberg_ops.maintenance.orphans
   :members:
   :undoc-members:

Health Report
-------------

.. automodule:: iceberg_ops.maintenance.advisor
   :members:
   :undoc-members:

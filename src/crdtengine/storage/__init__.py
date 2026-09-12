"""Pluggable embedded storage substrate.

:class:`StorageEngine` decouples the CRDT / constraint logic from the physical
storage backend (SQLite with WAL, in-memory, or a future RocksDB/Pebble port).
"""
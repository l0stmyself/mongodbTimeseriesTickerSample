from __future__ import annotations
"""
Creates and configures the MongoDB time series collection.

Follows all best practices from:
  https://www.mongodb.com/docs/manual/core/timeseries/timeseries-best-practices/

Key decisions:
  - timeField = "timestamp"  (when the tick was recorded)
  - metaField = "meta"       (contains {symbol, exchange} — stable identifiers)
  - granularity = "seconds"  (data arrives every 1s per stock → bucket span up to 1 hour)
  - Secondary indexes on meta.symbol and timestamp for efficient queries
"""

from pymongo import MongoClient, WriteConcern
from pymongo.errors import CollectionInvalid


def setup_collection(
    client: MongoClient,
    database: str,
    collection: str,
    time_field: str = "timestamp",
    meta_field: str = "meta",
    granularity: str = "seconds",
    expire_after_seconds: int | None = None,
    drop_existing: bool = False,
) -> None:
    """
    Create the time series collection with optimal configuration.

    Parameters
    ----------
    client : MongoClient
        Connected MongoDB client.
    database : str
        Database name.
    collection : str
        Collection name.
    time_field : str
        Name of the timestamp field.
    meta_field : str
        Name of the metadata field (contains stable identifiers).
    granularity : str
        Bucket granularity: "seconds", "minutes", or "hours".
        For per-second data, use "seconds" → max bucket span = 1 hour.
    expire_after_seconds : int, optional
        TTL: automatically remove documents after this many seconds.
    drop_existing : bool
        If True, drop the collection before creating it.
    """
    db = client[database]

    if drop_existing and collection in db.list_collection_names():
        print(f"  Dropping existing collection: {database}.{collection}")
        db.drop_collection(collection)

    # Build the create_collection kwargs
    ts_options = {
        "timeField": time_field,
        "metaField": meta_field,
        "granularity": granularity,
    }

    create_kwargs = {"timeseries": ts_options}

    if expire_after_seconds and expire_after_seconds > 0:
        create_kwargs["expireAfterSeconds"] = expire_after_seconds

    try:
        db.create_collection(collection, **create_kwargs)
        print(f"  Created time series collection: {database}.{collection}")
        print(f"    timeField:   {time_field}")
        print(f"    metaField:   {meta_field}")
        print(f"    granularity: {granularity}")
        if expire_after_seconds:
            print(f"    TTL:         {expire_after_seconds}s")
    except CollectionInvalid:
        print(f"  Collection {database}.{collection} already exists — reusing.")

    # -----------------------------------------------------------------------
    # Create secondary indexes (best practice for query performance)
    # MongoDB 6.3+ creates a default compound index on {metaField, timeField},
    # but we add explicit indexes for common query patterns.
    # -----------------------------------------------------------------------
    coll = db[collection]

    # Index on meta.symbol for equality lookups (e.g., "give me RELIANCE ticks")
    coll.create_index(
        [("meta.symbol", 1)],
        name="idx_meta_symbol",
        background=True,
    )

    # Compound index on meta.symbol + timestamp for range queries
    # e.g., "RELIANCE ticks between 09:15 and 09:30"
    coll.create_index(
        [("meta.symbol", 1), ("timestamp", -1)],
        name="idx_meta_symbol_timestamp",
        background=True,
    )

    # Compound index on meta.exchange + timestamp for exchange-wide queries
    coll.create_index(
        [("meta.exchange", 1), ("timestamp", -1)],
        name="idx_meta_exchange_timestamp",
        background=True,
    )

    print("  Secondary indexes created.")


def print_collection_stats(client: MongoClient, database: str, collection: str):
    """Print storage statistics for the collection."""
    db = client[database]
    stats = db.command("collStats", collection)
    size_mb = stats.get("size", 0) / (1024 * 1024)
    storage_mb = stats.get("storageSize", 0) / (1024 * 1024)
    count = stats.get("count", 0)
    avg_obj_size = stats.get("avgObjSize", 0)

    print(f"\n  Collection Stats: {database}.{collection}")
    print(f"    Documents:    {count:>12,}")
    print(f"    Avg doc size: {avg_obj_size:>12,.0f} bytes")
    print(f"    Data size:    {size_mb:>12,.2f} MB")
    print(f"    Storage size: {storage_mb:>12,.2f} MB")
    if size_mb > 0:
        ratio = size_mb / max(storage_mb, 0.001)
        print(f"    Compression:  {ratio:>12,.2f}x")

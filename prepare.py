#!/usr/bin/env python3
"""
Query Planner Challenge - PREPARE PHASE (Final, Deterministic, M2-Optimized)
-------------------------------------------------------------------------
Uses Polars for scalable CSV-to-Parquet conversion and
DuckDB for memory-safe partitioning and final aggregation.
"""

import duckdb
import polars as pl
import time
from pathlib import Path
import argparse
import sys
import os
import shutil # Import shutil for rmtree

# -------------------
# Configuration
# -------------------
BASE_DIR = "tmp"
DB_PATH = Path(f"{BASE_DIR}/events.duckdb")
RAW_PARQUET_PATH = Path(f"{BASE_DIR}/events_raw.parquet")
FINAL_PARQUET_PATH = Path(f"{BASE_DIR}/events.parquet")
# TABLE_NAME is not used for persistence

# Use a standard timezone for local date conversion
LOCAL_TIMEZONE = "America/Los_Angeles"
# Set a 14GB memory limit for DuckDB to avoid M2 swap hell
DUCKDB_MEMORY_LIMIT = "14GB"

def get_dir_size(start_path = '.'):
    """Calculates the total size of a directory in MB."""
    total_size = 0
    for dirpath, dirnames, filenames in os.walk(start_path):
        for f in filenames:
            fp = os.path.join(dirpath, f)
            # skip if it is symbolic link
            if not os.path.islink(fp):
                total_size += os.path.getsize(fp)
    return total_size / (1024 * 1024) # Convert bytes to MB


def prepare_database(data_dir: Path):
    """
    Runs the full ETL and aggregation pipeline.
    """
    csv_files = list(data_dir.glob("events_part_*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No events_part_*.csv found in {data_dir}")

    print(f"🟩 Starting Prepare Phase: {len(csv_files)} CSVs from {data_dir}...")
    
    # --- 1. Polars ETL Phase (CSV to Single Parquet) ---
    print(f"🟦 [Polars] Starting streaming CSV-to-Parquet conversion...")
    t0 = time.time()

    csv_schema = {
        'ts': pl.Utf8, 'type': pl.Utf8, 'auction_id': pl.Utf8,
        'advertiser_id': pl.Utf8, 'publisher_id': pl.Utf8,
        'bid_price': pl.Utf8, 'user_id': pl.Utf8,
        'total_price': pl.Utf8, 'country': pl.Utf8
    }

    # All columns that need NULLIF('', NULL)
    nullif_cols = ["ts", "advertiser_id", "publisher_id", "bid_price", "total_price"]

    q = (
        pl.scan_csv(
            f"{data_dir}/events_part_*.csv",
            schema=csv_schema, has_header=True, try_parse_dates=False
        )
        .with_columns([
            # Apply NULLIF logic to all required columns
            pl.when(pl.col(c) == "").then(None).otherwise(pl.col(c)).name.keep()
            for c in nullif_cols
        ])
        .with_columns([
            # Handle Timestamps
            pl.col("ts").cast(pl.Float64, strict=False)
                .cast(pl.Int64, strict=False)
                .cast(pl.Datetime(time_unit="ms"))
                .dt.replace_time_zone("UTC").alias("ts"),
            
            # Handle Integers
            pl.col("advertiser_id").cast(pl.Float64, strict=False)
                .cast(pl.Int32, strict=False).alias("advertiser_id"),
            
            pl.col("publisher_id").cast(pl.Float64, strict=False)
                .cast(pl.Int32, strict=False).alias("publisher_id"),
            
            pl.col("bid_price").cast(pl.Utf8),
            pl.col("total_price").cast(pl.Utf8),
        ])
        # Generate ALL local date parts in Polars
        .with_columns(
            pl.col("ts").dt.convert_time_zone(LOCAL_TIMEZONE).alias("ts_local")
        )
        .with_columns([
            pl.col("ts_local").dt.date().alias("day"),
            pl.col("ts_local").dt.truncate("1w").alias("week"), # Timestamp
            pl.col("ts_local").dt.truncate("1h").alias("hour"), # Timestamp
            pl.col("ts_local").dt.strftime("%Y-%m-%d %H:%M").alias("minute") # String
        ])
        .drop("ts_local") # Clean up intermediate column
        .filter(pl.col("type").is_not_null())
    )

    try:
        q.sink_parquet(
            RAW_PARQUET_PATH,
            compression="snappy"
        )
    except Exception as e:
        print(f"❌ [Polars] Error during Parquet sink: {e}")
        sys.exit(1)

    print(f"✅ [Polars] Raw Parquet file written to {RAW_PARQUET_PATH}. ({time.time() - t0:.2f}s)")

    # --- 2. DuckDB Partitioning Phase ---
    print(f"🟦 [DuckDB] Partitioning Parquet data from {RAW_PARQUET_PATH}...")
    t1 = time.time()
    con_convert = duckdb.connect()
    con_convert.execute(f"PRAGMA memory_limit = '{DUCKDB_MEMORY_LIMIT}';")
    
    try:
        # Cast to DOUBLE here to match baseline precision
        con_convert.execute(f"""
            COPY (
                SELECT
                    ts,
                    minute,
                    day,
                    week,
                    hour,
                    type,
                    advertiser_id,
                    publisher_id,
                    user_id,
                    auction_id,
                    bid_price::DOUBLE AS bid_price,
                    country,
                    total_price::DOUBLE AS total_price
                FROM read_parquet('{RAW_PARQUET_PATH}')
            )
            TO '{FINAL_PARQUET_PATH}'
            (FORMAT PARQUET, PARTITION_BY (country, type), COMPRESSION 'snappy', OVERWRITE_OR_IGNORE 1);
        """)
    except Exception as e:
        print(f"❌ [DuckDB] Error during Parquet partitioning: {e}")
        sys.exit(1)
        
    con_convert.close()
    print(f"✅ [DuckDB] Partitioned Parquet written to {FINAL_PARQUET_PATH}. ({time.time() - t1:.2f}s)")
    
    try:
        os.remove(RAW_PARQUET_PATH)
        print(f"✅ Cleaned up intermediate file: {RAW_PARQUET_PATH}")
    except Exception as e:
        print(f"⚠️ Could not remove intermediate file: {e}")

    # --- 3. DuckDB Aggregation Phase ---
    print(f"🟦 [DuckDB] Building aggregate tables in {DB_PATH}...")
    t2 = time.time()
    con_agg = duckdb.connect(str(DB_PATH))
    
    # --- PRAGMA SETTINGS ---
    # Set memory limit to prevent OOM crash
    con_agg.execute(f"PRAGMA memory_limit = '{DUCKDB_MEMORY_LIMIT}';")
    # Set threads to use all available cores for aggregation
    con_agg.execute(f"PRAGMA threads = {os.cpu_count() or 4};")
    
    # --- FIXED PATHS (THE 3 FIXES) ---
    READ_PATH = f"'{FINAL_PARQUET_PATH}'"
    IMPRESSION_PATH = f"'{FINAL_PARQUET_PATH}/*/type=impression/*.parquet'"
    PURCHASE_PATH = f"'{FINAL_PARQUET_PATH}/*/type=purchase/*.parquet'"

    print("    -> Building aggregate tables directly from Parquet...")
    
    print("    -> Caching 'events_slim' for COUNT queries...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE events_slim AS
        SELECT type, country, advertiser_id
        FROM read_parquet({READ_PATH}, hive_partitioning=1);
    """)

    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_purchases_summary AS
        SELECT country,
               SUM(total_price) AS sum_total_price,
               COUNT(total_price) AS count_total_price,
               COUNT(*) AS event_count
        FROM read_parquet({PURCHASE_PATH})
        GROUP BY country;
    """)
    
    # --- REPLACEMENT FOR agg_bids_summary (START) ---
    # We create multiple, smaller, targeted tables to avoid OOM
    
    print("    -> Caching 'agg_bids_by_day_country'...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_bids_by_day_country AS
        SELECT day, country, week, hour, -- 'week' and 'hour' are good for filtering
               SUM(bid_price) AS sum_bid_price,
               COUNT(bid_price) AS count_bid_price,
               COUNT(*) AS event_count
        FROM read_parquet({IMPRESSION_PATH})
        GROUP BY ALL;
    """) 

    print("    -> Caching 'agg_bids_by_publisher'...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_bids_by_publisher AS
        SELECT publisher_id, country, day, week, -- Add common filter columns
               SUM(bid_price) AS sum_bid_price,
               COUNT(bid_price) AS count_bid_price,
               COUNT(*) AS event_count
        FROM read_parquet({IMPRESSION_PATH})
        GROUP BY ALL;
    """) 
    
    print("    -> Caching 'agg_bids_by_minute'...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_bids_by_minute AS
        SELECT minute, day, -- 'day' is good for filtering
               SUM(bid_price) AS sum_bid_price,
               COUNT(bid_price) AS count_bid_price,
               COUNT(*) AS event_count
        FROM read_parquet({IMPRESSION_PATH})
        GROUP BY ALL;
    """)
    
    # --- Q15 FIX: Combined bids and counts by country ---
    print("    -> Caching 'agg_bids_and_counts_by_country' (Q15 Fix)...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_bids_and_counts_by_country AS
        SELECT 
            country,
            -- sum_bid_price: only non-null/non-zero bids (from impressions)
            SUM(CASE WHEN type = 'impression' THEN bid_price ELSE 0 END) AS sum_bid_price,
            -- count_bid_price: only non-null bids (from impressions) for AVG denominator
            SUM(CASE WHEN type = 'impression' THEN 1 ELSE 0 END) AS count_bid_price,
            -- event_count: total rows (serves + impressions)
            COUNT(*) AS event_count
        FROM read_parquet({READ_PATH}, hive_partitioning=1)
        WHERE type IN ('serve', 'impression')
        GROUP BY country;
    """)
    
    # --- REPLACEMENT FOR agg_bids_summary (END) ---
    
    
    # --- NEW TABLE FOR Q8 FIX ---
    print("    -> Caching 'impression_publishers' (Q8 Fix)...")
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE impression_publishers AS
        SELECT publisher_id
        FROM read_parquet({IMPRESSION_PATH});
    """)
    # --- END Q8 FIX ---
    
    
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_counts_summary AS
        SELECT advertiser_id, type, COUNT(*) AS event_count
        FROM events_slim 
        GROUP BY advertiser_id, type;
    """)
    
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_counts_by_country_type AS
        SELECT country, type, COUNT(*) AS event_count
        FROM events_slim 
        GROUP BY country, type;
    """)
    
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_purchases_by_day AS
        SELECT day,
               SUM(total_price) AS sum_total_price,
               COUNT(total_price) AS count_total_price,
               COUNT(*) AS event_count
        FROM read_parquet({PURCHASE_PATH})
        GROUP BY day;
    """)

    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_purchases_by_user_id AS
        SELECT user_id,
               SUM(total_price) AS sum_total_price,
               COUNT(total_price) AS count_total_price,
               COUNT(*) AS event_count
        FROM read_parquet({PURCHASE_PATH})
        GROUP BY user_id;
    """)
    
    con_agg.execute(f"""
        CREATE OR REPLACE TABLE agg_purchases_by_country_week AS
        SELECT country, week,
               SUM(total_price) AS sum_total_price,
               COUNT(total_price) AS count_total_price,
               COUNT(*) AS event_count
        FROM read_parquet({PURCHASE_PATH})
        GROUP BY ALL;
    """)
    
    con_agg.execute("DROP TABLE events_slim;")
    print("    -> Dropped intermediate table 'events_slim'.")


    con_agg.close()
    print(f"✅ [DuckDB] Aggregate tables built. ({time.time() - t2:.2f}s)")
    print(f"\n🟩 Prepare Phase Complete. Total time: {time.time() - t0:.2f}s")


# -------------------
# Main Entry Point
# -------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="DuckDB Benchmark - PREPARE PHASE (Polars+DuckDB)"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        required=True,
        help="The folder where the input CSVs are located"
    )

    args = parser.parse_args()
    
    print(f"🧹 Cleaning up '{BASE_DIR}' directory...")
    if Path(BASE_DIR).exists():
        shutil.rmtree(BASE_DIR)
    Path(BASE_DIR).mkdir(parents=True, exist_ok=True)
    
    prepare_database(args.data_dir)
    
    # --- Calculate and print disk usage ---
    final_disk_mb = get_dir_size(BASE_DIR)
    final_disk_gb = final_disk_mb / 1024
    print("\n" + "="*20)
    print("      RESOURCES USED")
    print("="*20)
    print(f"📀 Total Disk Usage (tmp/): {final_disk_mb:.2f} MB ({final_disk_gb:.2f} GB)")
    print("="*20)
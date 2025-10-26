#!/usr/bin/env python3
"""
Query Planner Challenge - RUN PHASE
------------------------------------
(Final, Deterministic)

Connects to the pre-built DuckDB database,
runs JSON queries (from a file) through the query_planner,
executes the optimized SQL, and reports timings in MILLISECONDS.
"""

import duckdb
import time
from pathlib import Path
import csv
import argparse
import json
from query_planner import get_optimized_sql


# -------------------
# Configuration
# -------------------
BASE_DIR = "tmp"
DB_PATH = Path(f"{BASE_DIR}/events.duckdb")
TABLE_NAME = "events" 


# -------------------
# Run Queries
# -------------------
def run(queries, out_dir: Path):
    """
    Executes a list of query objects against the database.
    """
    # Ensure DB file exists
    if not DB_PATH.exists():
        print(f"❌ Error: Database file not found at {DB_PATH}")
        print(f"Please run 'python prepare_working.py --data-dir ...' first.")
        return

    # Ensure out directory exists
    out_dir.mkdir(parents=True, exist_ok=True)

    # We connect to the DB file that contains the *aggregate* tables.
    con = duckdb.connect(str(DB_PATH), read_only=True)
    
    
    print(f"🟩 Starting Run Phase: Connected to {DB_PATH} (Read-Only, 1 Thread)")
    
    results = []
    for i, q in enumerate(queries, 1):
        # Get the optimized SQL from the planner.
        # This will be either for an 'agg_' table or the Parquet fallback.
        sql = get_optimized_sql(q)
        
        print(f"\n🟦 Query {i} (JSON):\n{q}")
        print(f"SQL (Optimized):\n{sql}")

        t0 = time.time()
        res = con.execute(sql)
        cols = [d[0] for d in res.description]
        rows = res.fetchall()
        # Multiply by 1000 to get milliseconds
        dt_ms = (time.time() - t0) * 1000

        print(f"✅ Rows: {len(rows)} | Time: {dt_ms:.3f}ms")

        # Write results to CSV
        out_path = out_dir / f"q{i}.csv"
        with out_path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(cols)
            w.writerows(rows)

        results.append({"query": i, "rows": len(rows), "time": dt_ms})
    
    con.close()

    print("\n" + "="*20)
    print("Run Phase Summary (in Milliseconds):")
    print("="*20)
    for r in results:
        print(f"Q{r['query']}: {r['time']:.3f}ms ({r['rows']} rows)")
    
    total_time = sum(r['time'] for r in results)
    print(f"Total query time: {total_time:.3f}ms")


# -------------------
# Main Entry Point
# -------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="DuckDB Benchmark - RUN PHASE"
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        required=True,
        help="Where to output query results"
    )
    parser.add_argument(
        "--query-file",
        type=Path,
        required=True,
        help="Path to the JSON file containing the list of queries"
    )

    args = parser.parse_args()

    # --- Load queries from the specified JSON file ---
    print(f"🟦 Loading queries from {args.query_file}...")
    try:
        with args.query_file.open("r") as f:
            queries_from_file = json.load(f)
        if not isinstance(queries_from_file, list):
            raise ValueError("Query file must contain a JSON list of query objects.")
    except json.JSONDecodeError:
        print(f"❌ Error: Failed to decode JSON from {args.query_file}.")
        exit(1)
    except FileNotFoundError:
        print(f"❌ Error: Query file not found at {args.query_file}.")
        exit(1)
    except Exception as e:
        print(f"❌ Error loading query file: {e}")
        exit(1)
    
    # Pass the loaded queries to the run function
    run(queries_from_file, args.out_dir)
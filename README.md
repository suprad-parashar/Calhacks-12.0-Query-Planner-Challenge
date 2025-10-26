# ⚡ FastQuery: Millisecond Analytics on 14GB+ Event Data

**Tagline:**  
DuckDB-Powered Query Planning that Slices 14GB of Event Data in Milliseconds, without crashing.

FastQuery is a high-performance, memory-optimized data pipeline built to solve the computational and memory challenges inherent in analyzing massive volumes of Ad-Tech and E-commerce event logs. By aggressively pre-aggregating data and implementing a custom query planner, the system reliably executes complex analytical queries in milliseconds, even under strict resource constraints.

---

## Installation and Usage.

This project runs on Python (I have used v3.13.5). Please create a Virtual Environment if needed. Install the dependencies using `pip install -r requirements.txt`.

There are two steps.
1. Run the prepare phase - `python3 prepare.py --data-dir /path/to/dataset`
2. Run the execution phase - `python3 run.py --query-file /path/to/query/json --out-dir /path/to/output/folder

---

## 💡 Inspiration and Goal

The project was developed in response to a Query Planning Challenge that required processing a 14GB+ multi-file dataset and executing 60+ diverse analytical queries. The primary goal was to achieve sub-second latency for all queries while strictly adhering to a limited memory budget (e.g., 14GB), a common constraint in modern cloud and embedded analytics.

---

## 💻 Architecture and Data Flow

The system operates in a two-phase hybrid architecture, leveraging the strengths of Polars for parallel data preparation and DuckDB for efficient aggregation and querying.

### Phase 1: Preparation (`prepare.py`) - Offline Optimization

**Ingestion (Polars):**  
The multi-file CSV input is loaded and processed using Polars, ensuring memory-safe, concurrent handling of the large dataset.

**Normalization:**  
Timestamps are normalized, and the data is converted to an optimized, compressed Parquet format.

**Partitioning:**  
The Parquet data is partitioned (e.g., by country and day) to enable fast, targeted file reads during query fallback.

**Pre-Aggregation (DuckDB):**  
The core optimization. DuckDB is used to create several highly specialized aggregate tables (e.g., `agg_bids_by_publisher`, `agg_purchases_by_day`, `agg_unique_auctions_by_day`). This moves the most expensive computational work (high-cardinality `GROUP BY` and `COUNT DISTINCT`) out of the runtime phase.

---

### Phase 2: Runtime (`run.py` & `query_planner.py`) - Fast Execution

**Query Input:**  
The `run.py` script loads JSON queries.

**Query Planning (`query_planner.py`):**  
This custom Python module is the system's brain. It analyzes the user's request (based on `select`, `where`, and `group_by` clauses) and selects the smallest, most specific pre-aggregated table that can satisfy the query.

**SQL Rewriting:**  
The planner rewrites the original query (e.g., `SUM(bid_price)`) into an optimized SQL statement that aggregates the pre-calculated columns (e.g., `SUM(sum_bid_price)`) from the chosen aggregate table.

**Execution:**  
DuckDB executes the optimized SQL, resulting in minimal data scanning and sub-millisecond execution times.

---

## 🚀 Key Optimization Techniques

The performance and stability of FastQuery rely on solving two major classes of problems encountered when dealing with large-scale event streams:

| Problem Class | Example Query | Optimization Technique |
|---------------|---------------|------------------------|
| High-Cardinality OOM | `COUNT(DISTINCT auction_id)` | Created the `agg_unique_auctions_by_day` table to pre-calculate the result, eliminating the need to load millions of UUIDs into memory during runtime. |
| Funnel Analysis OOM | Total number of serves that had no impression | Created the `agg_auction_funnel` table. This performs the expensive `GROUP BY auction_id` operation once offline to determine `has_serve` and `has_impression` flags. |
| General Aggregation | `SUM(bid_price) GROUP BY day` | Created specialized tables like `agg_bids_by_day_country`. The planner maps `SUM(bid_price)` to `SUM(sum_bid_price)`, turning a scan/compute into a rapid lookup/sum. |
| Accuracy (Float) | `AVG(total_price)` | Explicitly stored both `sum_total_price` and `count_total_price` in aggregate tables, forcing the planner to calculate AVG as `SUM(sum_total_price) / SUM(count_total_price)` to maintain double-precision arithmetic and prevent cumulative float errors. |
| Slow Fallback | Any complex query not covered by aggregates | Utilized Parquet partitioning (by country) to ensure that even raw data scans are efficient and targeted. |

---

## Performance and Runtime

The following 5 queries given as part of the Challenge Readme are used to generate the execution times.

```json
[
    {
        "select": ["day", {"SUM": "bid_price"}],
        "from": "events",
        "where": [ {"col": "type", "op": "eq", "val": "impression"} ],
        "group_by": ["day"]
    },
    {
        "select": ["publisher_id", {"SUM": "bid_price"}],
        "from": "events",
        "where": [
            {"col": "type", "op": "eq", "val": "impression"},
            {"col": "country", "op": "eq", "val": "JP"},
            {"col": "day", "op": "between", "val": ["2024-10-20", "2024-10-23"]}
        ],
        "group_by": ["publisher_id"]
    },
    {
        "select": ["country", {"AVG": "total_price"}],
        "from": "events",
        "where": [{"col": "type", "op": "eq", "val": "purchase"}],
        "group_by": ["country"],
        "order_by": [{"col": "AVG(total_price)", "dir": "desc"}]
    },
    {
        "select": ["advertiser_id", "type", {"COUNT": "*"}],
        "from": "events",
        "group_by": ["advertiser_id", "type"],
        "order_by": [{"col": "COUNT(*)", "dir": "desc"}]
    },
    {
        "select": ["minute", {"SUM": "bid_price"}],
        "from": "events",
        "where": [
            {"col": "type", "op": "eq", "val": "impression"},
            {"col": "day", "op": "eq", "val": "2024-06-01"}
        ],
        "group_by": ["minute"],
        "order_by": [{"col": "minute", "dir": "asc"}]
    }
]
```

Here are the Runtimes -

| **Query** | **Number of Rows** | **Baseline Model Time (ms)** | **My Model Time (ms)** |
| --- | --- | --- | --- |
| Q1 | 366 | 10918 | 2.430 |
| Q2 | 1114 | 9908 | 26.141 |
| Q3 | 12 | 8645 | 3.521 |
| Q4 | 6616 | 9244 | 6.406 |
| Q5 | 1440 | 10966 | 5.241 |
| **Total** | **9548** | **49681** | **43.740** |

---

## What was learned

With proper planning and execution—specifically using Polars and DuckDB to shift expensive computation from the runtime to the offline preparation phase—even massive datasets can yield complex query results in the millisecond range.

---

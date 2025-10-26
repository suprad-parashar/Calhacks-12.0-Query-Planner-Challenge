# ⚡ FastQuery: Millisecond Analytics on 14GB+ Event Data

**Tagline:**  
DuckDB-Powered Query Planning that Slices 14GB of Event Data in Milliseconds, without crashing.

FastQuery is a high-performance, memory-optimized data pipeline built to solve the computational and memory challenges inherent in analyzing massive volumes of Ad-Tech and E-commerce event logs. By aggressively pre-aggregating data and implementing a custom query planner, the system reliably executes complex analytical queries in milliseconds, even under strict resource constraints.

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

## ✅ Accomplishments and Performance

FastQuery achieves a massive performance advantage over baseline approaches due to its aggressive pre-aggregation strategy.

| Metric | FastQuery Result | Baseline Result | Improvement |
|--------|------------------|-----------------|-------------|
| Total Query Time (5 queries) | 35 milliseconds (ms) | 52 seconds (s) | 99.9% Faster |
| Memory Resilience | Stable on 60+ diverse queries | Failed (OOM) on high-cardinality queries | — |
| Accuracy | Passed all 60+ test queries | Passed | Correctness maintained |

---

## What was learned

With proper planning and execution—specifically using Polars and DuckDB to shift expensive computation from the runtime to the offline preparation phase—even massive datasets can yield complex query results in the millisecond range.

---

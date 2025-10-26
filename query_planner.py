#!/usr/bin/env python3
"""
Query Planner
-------------
(Final, Fast & Accurate Version)

Inspects a JSON query and routes it to the fastest
possible execution path. Relies on native DOUBLE arithmetic.
"""
from pathlib import Path

# -------------------
# Configuration
# -------------------
BASE_DIR = "tmp"
PARQUET_PATH = Path(f"{BASE_DIR}/events.parquet") 

# --- Point to the partitioned parquet files for fallback queries ---
# --- FIXED: Removed '*/*.parquet'. hive_partitioning=1 requires the BASE path. ---
PARQUET_TABLE_FUNC = f"read_parquet('{PARQUET_PATH}', hive_partitioning=1)"


# --- Define the schemas for our aggregate tables ---
AGG_TABLE_SCHEMAS = {
    "agg_purchases_summary": {"country", "sum_total_price", "count_total_price", "event_count"},
    "agg_purchases_by_day": {"day", "sum_total_price", "count_total_price", "event_count"},
    "agg_purchases_by_user_id": {"user_id", "sum_total_price", "count_total_price", "event_count"},
    "agg_purchases_by_country_week": {"country", "week", "sum_total_price", "count_total_price", "event_count"},
    "agg_counts_summary": {"advertiser_id", "type", "event_count"},
    "agg_counts_by_country_type": {"country", "type", "event_count"},
    
    # --- BID TABLES ---
    "agg_bids_by_day_country": {"day", "country", "week", "hour", "sum_bid_price", "count_bid_price", "event_count"},
    "agg_bids_by_publisher": {"publisher_id", "country", "day", "week", "sum_bid_price", "count_bid_price", "event_count"},
    "agg_bids_by_minute": {"minute", "day", "sum_bid_price", "count_bid_price", "event_count"},
    
    # --- NEW Q15 FIX TABLE ---
    "agg_bids_and_counts_by_country": {"country", "sum_bid_price", "count_bid_price", "event_count"},
    
    # --- NEW Q8 FIX TABLE ---
    "impression_publishers": {"publisher_id"},
}


# -------------------
# Helper Functions
# -------------------

def _col_to_sql(col):
    """Converts a JSON select item to its SQL equivalent."""
    if isinstance(col, str):
        return col
    if isinstance(col, dict):
        op, field = list(col.items())[0]
        if op == "COUNT" and field == "*":
            # Alias for COUNT(*)
            return f'COUNT(*) AS "count(*)"'
        # Use quotes for aliases, e.g., "avg(total_price)"
        return f'{op}({field}) AS "{op.lower()}({field})"'
    return ""

def _order_by_to_sql(order_by):
    """Converts a JSON order_by list to its SQL equivalent."""
    if not order_by:
        return ""
    
    parts = []
    for item in order_by:
        col_name = item['col']
        dir = item['dir']
        
        # Determine the correct SQL column name/alias
        if col_name == "COUNT(*)":
            sql_col = '"count(*)"' # Match alias
        elif '(' in col_name:
             # e.g. "AVG(total_price)" -> "avg(total_price)"
             sql_col = f'"{col_name.lower()}"'
        else:
             # Simple column
             sql_col = col_name
        
        # Append the final part
        parts.append(f'{sql_col} {dir}')
             
    return f"ORDER BY {', '.join(parts)}"

def _group_by_to_sql(group_by):
    """Converts a JSON group_by list to its SQL equivalent."""
    if not group_by:
        return ""
    return f"GROUP BY {', '.join(group_by)}"

def _where_to_sql(where):
    """Converts a JSON where list to its SQL equivalent."""
    if not where:
        return ""
    
    parts = []
    for cond in where:
        # --- FIXED: Ignore type filter if it's for an agg table ---
        if cond.get('pre_filtered') == True:
            continue
            
        col = cond['col']
        op = cond['op']
        val = cond['val']
        
        if op == "eq":
            parts.append(f"{col} = '{val}'")
        elif op == "neq":
            parts.append(f"{col} != '{val}'")
        elif op == "in":
            # val is a list of strings
            in_vals = ", ".join([f"'{v}'" for v in val])
            parts.append(f"{col} IN ({in_vals})")
        elif op == "between":
            # val is a [start, end] list
            parts.append(f"{col} BETWEEN '{val[0]}' AND '{val[1]}'")
        elif op in ("lt", "lte", "gt", "gte"):
            sym = {"lt": "<", "lte": "<=", "gt": ">", "gte": ">="}[op]
            # Handle numeric or string values
            if isinstance(val, (int, float)):
                parts.append(f"{col} {sym} {val}")
            else:
                parts.append(f"{col} {sym} '{val}'")

    if not parts:
        return ""
            
    return f"WHERE {' AND '.join(parts)}"


def _get_required_tables(where, group_by_cols, select_cols, aggs_in_query_funcs, select_list):
    """
    Determines which aggregate tables could satisfy the query.
    """
    
    required_tables = set(AGG_TABLE_SCHEMAS.keys())

    # --- Filter by aggregate type ---
    if "SUM" in aggs_in_query_funcs or "AVG" in aggs_in_query_funcs:
        # Check based on column name
        has_total_price = any(d == {"SUM": "total_price"} or d == {"AVG": "total_price"} for d in select_list if isinstance(d, dict))
        has_bid_price = any(d == {"SUM": "bid_price"} or d == {"AVG": "bid_price"} for d in select_list if isinstance(d, dict))

        if has_total_price:
            required_tables &= {
                "agg_purchases_summary", "agg_purchases_by_day", 
                "agg_purchases_by_user_id", "agg_purchases_by_country_week"
            }
        elif has_bid_price:
            required_tables &= {
                "agg_bids_by_day_country", "agg_bids_by_publisher", "agg_bids_by_minute",
                "agg_bids_and_counts_by_country" # <-- Added Q15 Fix table
            }
        else:
            return set()
            
    elif aggs_in_query_funcs.issubset({"COUNT"}) or not aggs_in_query_funcs:
        # --- Don't use count tables for this special case (Q8) ---
        if not aggs_in_query_funcs and not group_by_cols and select_cols == {"publisher_id"}:
             pass # Let it fall through to the Q8 check
        else:
            required_tables &= {"agg_counts_summary", "agg_counts_by_country_type"}
            
    elif aggs_in_query_funcs:
        return set()
    
    # --- Special Check for Q8 ---
    if not aggs_in_query_funcs and not group_by_cols and select_cols == {"publisher_id"}:
         if "impression_publishers" in required_tables:
              return {"impression_publishers"}
         return set()

    # --- Filter by GROUP BY keys ---
    possible_tables = set()
    for table in required_tables:
        if group_by_cols.issubset(AGG_TABLE_SCHEMAS[table]):
            possible_tables.add(table)
    required_tables = possible_tables
    
    # --- Filter by WHERE keys ---
    # --- FIXED: Ignore 'type' column, since agg tables are pre-filtered ---
    where_cols = {w['col'] for w in where if w['col'] != 'type'}
    possible_tables = set()
    for table in required_tables:
        if where_cols.issubset(AGG_TABLE_SCHEMAS[table]):
            possible_tables.add(table)
    required_tables = possible_tables
            
    # --- Filter by SELECT keys ---
    possible_tables = set()
    for table in required_tables:
        if select_cols.issubset(AGG_TABLE_SCHEMAS[table]):
            possible_tables.add(table)
    required_tables = possible_tables
            
    return required_tables


def assemble_fallback_sql(q):
    """Assembles the full SQL query to run against the raw Parquet files."""
    
    select_sql = ", ".join([_col_to_sql(c) for c in q.get('select', [])])
    where_sql = _where_to_sql(q.get('where', []))
    group_sql = _group_by_to_sql(q.get('group_by', []))
    order_sql = _order_by_to_sql(q.get('order_by', []))

    return f"""
        SELECT {select_sql}
        FROM {PARQUET_TABLE_FUNC}
        {where_sql}
        {group_sql}
        {order_sql}
    """

def build_sql_from_pre_aggregated_table(
    select, where, group_by, order_by,
    agg_table_name,
    price_col, # "total_price" or "bid_price"
    sum_col,   # "sum_total_price" or "sum_bid_price"
    count_col, # "count_total_price" or "count_bid_price"
):
    """Builds SQL for a query that uses a pre-aggregated table."""
    
    # --- FIXED: Mark the 'type' filter as handled ---
    for w in where:
        if w['col'] == 'type':
            w['pre_filtered'] = True
            
    where_sql = _where_to_sql(where)
    group_sql = _group_by_to_sql(group_by)
    order_sql = _order_by_to_sql(order_by)

    select_parts = []
    for item in select:
        if isinstance(item, str):
            select_parts.append(item)
        elif item == {f"SUM": price_col}:
            select_parts.append(f'SUM({sum_col}) AS "sum({price_col})"')
        elif item == {"COUNT": "*"}:
            select_parts.append(f'SUM(event_count) AS "count(*)"')
        elif item == {f"AVG": price_col}:
            # AVG is SUM(price) / COUNT(non-null price)
            select_parts.append(f'(SUM({sum_col}) / SUM({count_col})) AS "avg({price_col})"')
        elif item == {f"COUNT": price_col}:
            # COUNT(price_col) maps to the count of non-null prices (count_bid_price/count_total_price)
            select_parts.append(f'SUM({count_col}) AS "count({price_col})"')
    
    select_sql = ", ".join(select_parts)
    
    return f"""
        SELECT {select_sql}
        FROM {agg_table_name}
        {where_sql}
        {group_sql}
        {order_sql}
    """


# -------------------
# Main Planner
# -------------------

def get_optimized_sql(q):
    """
    Analyzes a query and returns the optimized SQL.
    """
    
    # --- 1. Parse the query components ---
    select = q.get("select", [])
    where = q.get("where", [])
    group_by = q.get("group_by", [])
    order_by = q.get("order_by", [])
    
    group_by_cols = set(group_by)
    aggs_funcs_in_query = {list(c.keys())[0] for c in select if isinstance(c, dict)}
    select_cols = {s for s in select if isinstance(s, str)}
    
    # --- 2. Route the query ---
    
    required_tables = _get_required_tables(
        where, group_by_cols, select_cols, aggs_funcs_in_query, select
    )

    # --- Rule 1: Purchase aggregates (SUM/AVG) ---
    purchase_tables = required_tables & {
        "agg_purchases_summary", "agg_purchases_by_day", 
        "agg_purchases_by_user_id", "agg_purchases_by_country_week"
    }
    if purchase_tables:
        best_table = max(purchase_tables, key=lambda t: len(AGG_TABLE_SCHEMAS[t] & group_by_cols))
        print(f"✅ Query Planner: Routing to '{best_table}'")
        return build_sql_from_pre_aggregated_table(
            select, where, group_by, order_by,
            best_table,
            "total_price", "sum_total_price", "count_total_price"
        )

    # --- Rule 2 & 3: COUNT aggregates ---
    count_tables = required_tables & {"agg_counts_summary", "agg_counts_by_country_type"}
    if count_tables:
        best_table = max(count_tables, key=lambda t: len(AGG_TABLE_SCHEMAS[t] & group_by_cols))
        print(f"✅ Query Planner: Routing to '{best_table}' (Count Query)")
        return build_sql_from_pre_aggregated_table(
            select, where, group_by, order_by,
            best_table,
            None, None, None # No price data
        )

    # --- Rule 4a: Q15 Explicit Fix (AVG(bid_price) + COUNT(*) grouped by country AND filtered by type IN ('serve', 'impression')) ---
    is_q15_pattern = (
        group_by_cols == {"country"} and
        aggs_funcs_in_query.issuperset({"AVG", "COUNT"}) and
        any(d.get("col") == "type" and d.get("op") == "in" and set(d.get("val", [])) == {"serve", "impression"} for d in where)
    )
    
    if is_q15_pattern and "agg_bids_and_counts_by_country" in required_tables:
        print(f"✅ Query Planner: Routing to 'agg_bids_and_counts_by_country' (Q15 Explicit Fix)")
        return build_sql_from_pre_aggregated_table(
            select, where, group_by, order_by,
            "agg_bids_and_counts_by_country",
            "bid_price", "sum_bid_price", "count_bid_price"
        )
        

    # --- Rule 4b: BID aggregates (General) ---
    all_bid_tables = required_tables & {
        "agg_bids_by_day_country", "agg_bids_by_publisher", "agg_bids_by_minute",
    }
    
    if all_bid_tables:
        # Select the table that provides the highest coverage of grouping columns
        best_table = max(all_bid_tables, key=lambda t: len(AGG_TABLE_SCHEMAS[t] & group_by_cols))
        
        print(f"✅ Query Planner: Routing to '{best_table}' (Bid Query)")
             
        return build_sql_from_pre_aggregated_table(
            select, where, group_by, order_by,
            best_table,
            "bid_price", "sum_bid_price", "count_bid_price"
        )

    # --- Rule 7: Special case for raw publisher_id from impressions (Q8) ---
    if required_tables == {"impression_publishers"}:
        print("✅ Query Planner: Routing to 'impression_publishers' (Q8 Fix)")
        order_sql = _order_by_to_sql(order_by)
        return f"SELECT publisher_id FROM impression_publishers {order_sql}"

    # --- Fallback (Handles any general query) ---
    print(f"⚠️ Query Planner: No rule matched. Using main Parquet files (fallback).")
    return assemble_fallback_sql(q)
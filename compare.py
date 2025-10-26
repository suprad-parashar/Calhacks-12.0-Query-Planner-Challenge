#!/usr/bin/env python3
"""
Result Comparator
-----------------

Compares generated CSV results against a directory of
ground truth CSVs.

It handles:
- Unordered rows (by sorting lists).
- Floating point precision (by using math.isclose with a tolerance).

Usage:
  python compare_working.py --results-dir ./out --truth-dir ./results
"""

import csv
import argparse
from pathlib import Path
import sys
import math

def normalize_value(val):
    """
    Tries to convert a value to a float.
    If it fails, returns the original string.
    NO ROUNDING is done here.
    """
    if val is None or val == '':
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        # It's a string (e.g., "JP") or other non-numeric
        return val

def load_csv_data(filepath: Path):
    """
    Loads a CSV file.
    Returns (header_tuple, data_list_of_tuples)
    All numeric values are converted to float.
    """
    if not filepath.exists():
        raise FileNotFoundError(f"File not found: {filepath}")

    with filepath.open('r', newline='', encoding='utf-8') as f:
        reader = csv.reader(f)
        try:
            # Read and store the header
            header = tuple(next(reader))
        except StopIteration:
            # File is empty
            return (None, [])
        
        data_list = []
        for row in reader:
            # Normalize each value in the row and add to list as a tuple
            normalized_row = tuple(normalize_value(v) for v in row)
            data_list.append(normalized_row)
            
    return header, data_list

def get_query_num(f: Path):
    """Helper to sort query files by number."""
    try:
        return int(f.stem.replace('q', ''))
    except:
        return 0

def compare_files(result_file: Path, truth_file: Path):
    """
    Compares two CSV files using tolerance-based float comparison.
    Returns (bool_passed, str_message).
    """
    try:
        res_header, res_data = load_csv_data(result_file)
    except FileNotFoundError:
        return False, "Your result file was not found."
    except Exception as e:
        return False, f"Error reading your result file: {e}"

    try:
        truth_header, truth_data = load_csv_data(truth_file)
    except Exception as e:
        return False, f"Error reading ground truth file: {e}"

    # --- Header Check (SKIPPED AS REQUESTED) ---
    # Special case: allow empty file to pass if truth is also empty
    if res_header is None and truth_header is None and not res_data and not truth_data:
        return True, "Match (0 rows)"
        
    # NOTE: The explicit header comparison (res_header != truth_header) has been removed 
    # to fulfill the request. Comparison now relies solely on row counts and sorted data.

    # --- Row Count Check ---
    if len(res_data) != len(truth_data):
        return False, f"Row count mismatch. Expected {len(truth_data)}, got {len(res_data)}."

    # --- Data Check (Sort and Iterate) ---
    # Sort both lists to ensure canonical order for comparison
    try:
        res_data.sort()
        truth_data.sort()
    except TypeError as e:
        # This can happen if data has mixed types that can't be sorted (e.g., None and str)
        # We can try to fix this by converting None to a comparable string
        try:
            res_data.sort(key=lambda x: tuple(str(v) if v is None else v for v in x))
            truth_data.sort(key=lambda x: tuple(str(v) if v is None else v for v in x))
        except Exception as sort_e:
             return False, f"Failed to sort data (mixed types): {sort_e}"

    tolerance = 1e-5  # <-- Your requested tolerance

    for i in range(len(res_data)):
        row_res = res_data[i]
        row_truth = truth_data[i]

        if len(row_res) != len(row_truth):
            return False, f"Row length mismatch at sorted row {i}."

        for j in range(len(row_res)):
            val_res = row_res[j]
            val_truth = row_truth[j]

            is_res_float = isinstance(val_res, float)
            is_truth_float = isinstance(val_truth, float)

            if is_res_float and is_truth_float:
                # Both are floats, use tolerance comparison
                if not math.isclose(val_res, val_truth, abs_tol=tolerance, rel_tol=tolerance):
                     return False, f"Data mismatch (float) at sorted row {i+1}, col {j+1}.\n  - Expected: {val_truth}\n  - Got: {val_res}"
            
            elif val_res != val_truth:
                # Not both floats (strings, None, or type mismatch), use exact comparison
                return False, f"Data mismatch (exact) at sorted row {i+1}, col {j+1}.\n  - Expected: {val_truth}\n  - Got: {val_res}"

    return True, f"Match ({len(truth_data)} rows)"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Compare submission CSVs against ground truth CSVs."
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        required=True,
        help="Directory containing your generated CSV results (e.g., ./out)"
    )
    parser.add_argument(
        "--truth-dir",
        type=Path,
        required=True,
        help="Directory containing the ground truth CSV results (e.g., ./results)"
    )

    args = parser.parse_args()

    # Find and sort ground truth files
    truth_files = list(args.truth_dir.glob("q*.csv"))
    truth_files.sort(key=get_query_num)

    if not truth_files:
        print(f"❌ No ground truth files (q*.csv) found in {args.truth_dir}")
        sys.exit(1)

    print(f"Comparing {len(truth_files)} queries...\n")

    all_passed = True
    passed_count = 0

    for truth_file in truth_files:
        query_name = truth_file.name
        result_file = args.results_dir / query_name
        
        print(f"--- Comparing {query_name} ---")
        
        passed, message = compare_files(result_file, truth_file)
        
        if passed:
            print(f"✅ PASS: {message}")
            passed_count += 1
        else:
            print(f"❌ FAIL: {message}")
            all_passed = False
        print("")

    # --- Final Summary ---
    print("="*20)
    print("      SUMMARY")
    print("="*20)
    if all_passed:
        print(f"🎉 All {passed_count}/{len(truth_files)} queries passed! 🎉")
    else:
        print(f"🔥 {passed_count}/{len(truth_files)} queries passed. See errors above.")
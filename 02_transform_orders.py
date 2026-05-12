# ============================================
# Notebook: 02_transform_orders
# Purpose: Clean and transform raw order data for analytics
#          - Filter active orders
#          - Validate data quality
#          - Enrich with customer information
# 
# Owner: Data Engineering Team | Updated: 2024-05-11
# 
# INPUTS:
#   - raw_orders (Delta table)
#   - customer_dim (lookup table)
# 
# OUTPUTS:
#   - clean_orders (Delta table)
#   - notebook_logs (Delta table - via logging utility)
# 
# DEPENDENCIES:
#   - _logging_utilities notebook (shared utilities)
#   - 01_extract_orders (upstream, feeds raw_orders)
# 
# EXECUTION MODES:
#   1. Standalone: Run directly in Fabric notebook
#   2. From DAG: Called with parameters from orchestrator notebook
#   3. From another notebook: Via %run and function call
# ============================================

# ===== CELL 1: CONFIGURATION =====
# These can be overridden by DAG parameters, but have sensible defaults for standalone execution

NOTEBOOK_NAME = "02_transform_orders"
LAKEHOUSE_NAME = "prod_analytics"  # Main lakehouse for this workspace

# Data locations
INPUT_TABLE = "raw_orders"
CUSTOMER_TABLE = "customer_dim"
OUTPUT_TABLE = "clean_orders"
LOG_TABLE = "notebook_logs"

# Processing parameters
BATCH_SIZE = 10000  # Records per write batch (memory optimization)
INACTIVE_STATUS = ["cancelled", "returned"]  # Status values to exclude
MIN_AMOUNT = 0.01  # Minimum order amount (filter out zero/negative orders)

# Get runtime parameters from DAG (with defaults for standalone execution)
try:
    # If running from DAG, these will be passed as parameters
    INPUT_TABLE = dbutils.widgets.get("input_table")
    OUTPUT_TABLE = dbutils.widgets.get("output_table")
    LOG_TABLE = dbutils.widgets.get("log_table")
except:
    # If running standalone, use defaults defined above
    pass

# ===================================

# ===== CELL 2: IMPORTS =====
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from datetime import datetime
import traceback
import time

# =============================

# ===== CELL 3: LOAD LOGGING UTILITIES =====
# Call the shared logging utilities notebook
try:
    %run "/Workspace/Notebooks/_logging_utilities"
except Exception as e:
    print(f"⚠ Warning: Could not load logging utilities")
    print(f"  Error: {str(e)}")
    print(f"  Continuing without Delta table logging (console logging only)")

# Initialize the log table if needed
try:
    initialize_log_table(LAKEHOUSE_NAME, LOG_TABLE)
except:
    print("Note: Could not initialize log table. Logging to console only.")

# ====================================

# ===== CELL 4: VALIDATION & UTILITY FUNCTIONS =====

def validate_input_table(table_name: str, required_columns: list) -> bool:
    """
    Validate that input table exists and has required columns.
    
    Args:
        table_name: Name of the table to validate
        required_columns: List of column names that must exist
    
    Returns:
        bool: True if validation passes
    
    Raises:
        ValueError: If validation fails
    """
    try:
        df = spark.read.table(table_name)
        
        # Check if table is empty
        if df.count() == 0:
            raise ValueError(f"Table '{table_name}' is empty")
        
        # Check for required columns
        missing_cols = set(required_columns) - set(df.columns)
        if missing_cols:
            raise ValueError(f"Table '{table_name}' missing required columns: {missing_cols}")
        
        return True
    
    except Exception as e:
        raise ValueError(f"Input validation failed for '{table_name}': {str(e)}")


def validate_output_quality(df: DataFrame, expected_columns: list, min_rows: int = 1) -> dict:
    """
    Validate the quality of the output DataFrame.
    
    Args:
        df: DataFrame to validate
        expected_columns: List of columns that should exist
        min_rows: Minimum number of rows expected
    
    Returns:
        dict: Validation results with counts of issues
    
    Raises:
        ValueError: If critical validation fails
    """
    validation_results = {
        "total_rows": 0,
        "missing_columns": [],
        "null_counts": {},
        "warnings": []
    }
    
    # Row count
    row_count = df.count()
    validation_results["total_rows"] = row_count
    
    if row_count < min_rows:
        raise ValueError(f"Output has {row_count} rows, expected at least {min_rows}")
    
    # Column check
    missing = set(expected_columns) - set(df.columns)
    if missing:
        raise ValueError(f"Output missing columns: {missing}")
    
    # Null check for critical columns
    for col in expected_columns:
        null_count = df.filter(df[col].isNull()).count()
        validation_results["null_counts"][col] = null_count
        
        if null_count > 0:
            warning = f"Column '{col}' has {null_count} null values"
            validation_results["warnings"].append(warning)
    
    return validation_results


def read_input_data(table_name: str) -> DataFrame:
    """
    Read input data from Delta table.
    
    Args:
        table_name: Name of the table to read
    
    Returns:
        DataFrame
    
    Raises:
        Exception: If read fails
    """
    try:
        df = spark.read.table(table_name)
        return df
    except Exception as e:
        raise Exception(f"Failed to read table '{table_name}': {str(e)}")


# ====================================

# ===== CELL 5: TRANSFORMATION FUNCTIONS =====

def filter_active_orders(df: DataFrame, inactive_statuses: list) -> DataFrame:
    """
    Filter out orders with inactive status.
    
    Args:
        df: Input DataFrame
        inactive_statuses: List of status values to exclude
    
    Returns:
        Filtered DataFrame
    """
    initial_count = df.count()
    
    # Filter out inactive statuses
    df_filtered = df.filter(~F.col("status").isin(inactive_statuses))
    
    filtered_count = df_filtered.count()
    removed_count = initial_count - filtered_count
    
    print(f"  Filtered: {removed_count} inactive orders removed ({filtered_count} remaining)")
    
    return df_filtered


def validate_order_amounts(df: DataFrame, min_amount: float) -> DataFrame:
    """
    Filter out orders with invalid amounts.
    
    Args:
        df: Input DataFrame
        min_amount: Minimum order amount to keep
    
    Returns:
        Filtered DataFrame
    """
    initial_count = df.count()
    
    df_filtered = df.filter(F.col("amount") >= min_amount)
    
    filtered_count = df_filtered.count()
    removed_count = initial_count - filtered_count
    
    print(f"  Amount validation: {removed_count} orders with amount < {min_amount} removed")
    
    return df_filtered


def parse_date_columns(df: DataFrame, date_columns: dict) -> DataFrame:
    """
    Parse string date columns to timestamp format.
    
    Args:
        df: Input DataFrame
        date_columns: Dict of {column_name: format_string}
                      Example: {"order_date": "yyyy-MM-dd", "created_at": "yyyy-MM-dd HH:mm:ss"}
    
    Returns:
        DataFrame with parsed dates
    """
    for col_name, date_format in date_columns.items():
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.to_timestamp(F.col(col_name), date_format)
            )
            print(f"  Parsed: {col_name} to timestamp")
    
    return df


def enrich_with_customer_data(df_orders: DataFrame, df_customers: DataFrame) -> DataFrame:
    """
    Join orders with customer dimension to enrich data.
    
    Args:
        df_orders: Orders DataFrame
        df_customers: Customer dimension DataFrame
    
    Returns:
        Joined DataFrame
    """
    df_enriched = df_orders.join(
        df_customers.select("customer_id", "customer_name", "segment"),
        on="customer_id",
        how="left"
    )
    
    # Check for unmatched customers
    unmatched = df_enriched.filter(F.col("customer_name").isNull()).count()
    if unmatched > 0:
        print(f"  ⚠ Warning: {unmatched} orders with no matching customer")
    
    print(f"  Enriched: Added customer dimension data")
    
    return df_enriched


def write_output_table(df: DataFrame, table_name: str, mode: str = "overwrite") -> int:
    """
    Write DataFrame to Delta table.
    
    Args:
        df: DataFrame to write
        table_name: Target table name
        mode: Write mode (overwrite, append)
    
    Returns:
        int: Number of rows written
    """
    row_count = df.count()
    
    df.write \
        .format("delta") \
        .mode(mode) \
        .saveAsTable(table_name)
    
    print(f"  Written: {row_count} rows to {table_name}")
    
    return row_count

# ====================================

# ===== CELL 6: MAIN EXECUTION FUNCTION =====

def main(
    input_table: str = INPUT_TABLE,
    output_table: str = OUTPUT_TABLE,
    log_table: str = LOG_TABLE,
    execution_id: str = None
) -> dict:
    """
    Main execution function for order transformation.
    
    This function orchestrates the entire transformation pipeline:
    1. Validate inputs
    2. Read data
    3. Apply transformations
    4. Validate output
    5. Write results
    
    Args:
        input_table: Name of input Delta table (default: raw_orders)
        output_table: Name of output Delta table (default: clean_orders)
        log_table: Name of log table (default: notebook_logs)
        execution_id: Unique execution ID for tracking
    
    Returns:
        dict: Execution metadata with status, row counts, etc.
    
    Raises:
        Exception: If critical error occurs
    """
    
    start_time = time.time()
    
    try:
        # Start logging
        if execution_id is None:
            execution_id = log_start(NOTEBOOK_NAME, log_table)
        else:
            log_event(
                level="INFO",
                message="Notebook execution started",
                notebook_name=NOTEBOOK_NAME,
                log_table_name=log_table,
                execution_id=execution_id
            )
        
        print(f"\n{'='*60}")
        print(f"Notebook: {NOTEBOOK_NAME}")
        print(f"Execution ID: {execution_id}")
        print(f"Input table: {input_table}")
        print(f"Output table: {output_table}")
        print(f"{'='*60}\n")
        
        # ===== STEP 1: VALIDATE INPUTS =====
        print("Step 1: Validating inputs...")
        validate_input_table(input_table, ["order_id", "customer_id", "status", "amount", "order_date"])
        print("  ✓ Input validation passed\n")
        
        # ===== STEP 2: READ DATA =====
        print("Step 2: Reading input data...")
        df = read_input_data(input_table)
        initial_row_count = df.count()
        print(f"  Read {initial_row_count} rows from {input_table}\n")
        
        # ===== STEP 3: TRANSFORMATIONS =====
        print("Step 3: Applying transformations...")
        
        # Filter inactive orders
        df = filter_active_orders(df, INACTIVE_STATUS)
        
        # Validate order amounts
        df = validate_order_amounts(df, MIN_AMOUNT)
        
        # Parse dates
        df = parse_date_columns(df, {
            "order_date": "yyyy-MM-dd",
            "created_at": "yyyy-MM-dd HH:mm:ss"
        })
        
        # Enrich with customer data (if customer table exists)
        try:
            df_customers = spark.read.table(CUSTOMER_TABLE)
            df = enrich_with_customer_data(df, df_customers)
        except Exception as e:
            log_event(
                level="WARNING",
                message=f"Could not join customer data: {str(e)}",
                notebook_name=NOTEBOOK_NAME,
                log_table_name=log_table,
                execution_id=execution_id
            )
            print(f"  ⚠ Skipping customer enrichment: {str(e)}\n")
        
        # ===== STEP 4: VALIDATE OUTPUT =====
        print("Step 4: Validating output quality...")
        validation = validate_output_quality(
            df,
            expected_columns=["order_id", "customer_id", "amount", "status"],
            min_rows=1
        )
        print(f"  Total rows: {validation['total_rows']}")
        for col, null_count in validation['null_counts'].items():
            print(f"    {col}: {null_count} nulls")
        if validation['warnings']:
            for warning in validation['warnings']:
                print(f"  ⚠ {warning}")
        print("  ✓ Output validation passed\n")
        
        # ===== STEP 5: WRITE OUTPUT =====
        print("Step 5: Writing output...")
        output_row_count = write_output_table(df, output_table)
        print()
        
        # ===== EXECUTION SUMMARY =====
        execution_time = time.time() - start_time
        
        result = {
            "status": "SUCCESS",
            "notebook": NOTEBOOK_NAME,
            "execution_id": execution_id,
            "input_rows": initial_row_count,
            "output_rows": output_row_count,
            "rows_removed": initial_row_count - output_row_count,
            "output_table": output_table,
            "execution_time_seconds": execution_time
        }
        
        # Log completion
        log_end(
            notebook_name=NOTEBOOK_NAME,
            status="SUCCESS",
            log_table_name=log_table,
            execution_id=execution_id,
            execution_time=execution_time,
            row_count=output_row_count
        )
        
        print(f"{'='*60}")
        print(f"EXECUTION SUMMARY")
        print(f"{'='*60}")
        for key, value in result.items():
            if key == "execution_time_seconds":
                print(f"  {key}: {value:.2f}s")
            else:
                print(f"  {key}: {value}")
        print(f"{'='*60}\n")
        
        return result
    
    except Exception as e:
        execution_time = time.time() - start_time
        error_trace = traceback.format_exc()
        
        # Log the error
        log_error(
            notebook_name=NOTEBOOK_NAME,
            error_message=str(e),
            log_table_name=log_table,
            execution_id=execution_id,
            error_trace=error_trace
        )
        
        log_end(
            notebook_name=NOTEBOOK_NAME,
            status="FAILED",
            log_table_name=log_table,
            execution_id=execution_id,
            execution_time=execution_time
        )
        
        print(f"\n{'='*60}")
        print(f"EXECUTION FAILED")
        print(f"{'='*60}")
        print(f"  Notebook: {NOTEBOOK_NAME}")
        print(f"  Error: {str(e)}")
        print(f"  Time: {execution_time:.2f}s")
        print(f"{'='*60}\n")
        
        # Re-raise so DAG sees the failure
        raise Exception(f"Notebook {NOTEBOOK_NAME} failed: {str(e)}") from e

# ====================================

# ===== CELL 7: EXECUTION =====

# This allows the notebook to be:
# 1. Run standalone
# 2. Called from another notebook via %run + function call
# 3. Called from DAG with parameters

if __name__ == "__main__":
    # Standalone execution
    result = main()
else:
    # Imported via %run - just define the function, don't execute
    print(f"✓ {NOTEBOOK_NAME} loaded as module. Call main() to execute.")

# ===============================

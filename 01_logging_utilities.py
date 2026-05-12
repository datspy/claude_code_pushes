# ============================================
# Notebook: _logging_utilities
# Purpose: Centralized logging functions for all notebooks
# This notebook is designed to be %run from other notebooks
# Owner: Data Engineering Team | Updated: 2024-05-11
# ============================================

# ===== CELL 1: IMPORTS & CONFIGURATION =====
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType, DoubleType
from pyspark.sql import DataFrame
import uuid
import os

# Get workspace and user info
workspace_id = spark.conf.get("spark.databricks.workspace.id", "unknown")
user_name = spark.conf.get("user.name", "system")

# ==========================================

# ===== CELL 2: LOG TABLE INITIALIZATION =====
def initialize_log_table(lakehouse_name: str, log_table_name: str = "notebook_logs") -> bool:
    """
    Create the log table if it doesn't exist.
    
    Args:
        lakehouse_name: Name of the lakehouse where logs will be stored
        log_table_name: Name of the log table (default: notebook_logs)
    
    Returns:
        bool: True if table exists or was created successfully
    """
    try:
        # Check if table exists
        spark.sql(f"DESCRIBE TABLE {log_table_name}")
        return True
    except:
        # Table doesn't exist, create it
        try:
            schema = StructType([
                StructField("log_id", StringType(), True),
                StructField("timestamp", TimestampType(), True),
                StructField("notebook_name", StringType(), True),
                StructField("level", StringType(), True),  # INFO, WARNING, ERROR, DEBUG
                StructField("message", StringType(), True),
                StructField("row_count", IntegerType(), True),
                StructField("execution_time_seconds", DoubleType(), True),
                StructField("error_trace", StringType(), True),
                StructField("workspace_id", StringType(), True),
                StructField("user_name", StringType(), True),
                StructField("execution_id", StringType(), True)
            ])
            
            df = spark.createDataFrame([], schema)
            df.write.format("delta").mode("overwrite").saveAsTable(log_table_name)
            print(f"✓ Created log table: {log_table_name}")
            return True
        except Exception as e:
            print(f"⚠ Warning: Could not create log table. Logs will print to console only.")
            print(f"  Error: {str(e)}")
            return False

# ============================================

# ===== CELL 3: LOGGING FUNCTIONS =====
def log_event(
    level: str,
    message: str,
    notebook_name: str,
    log_table_name: str = "notebook_logs",
    row_count: int = None,
    execution_time: float = None,
    error_trace: str = None,
    execution_id: str = None
) -> bool:
    """
    Log an event to both console and Delta table.
    
    Args:
        level: Log level (INFO, WARNING, ERROR, DEBUG)
        message: Log message
        notebook_name: Name of the notebook being executed
        log_table_name: Name of the log table
        row_count: (Optional) Number of rows processed
        execution_time: (Optional) Time taken in seconds
        error_trace: (Optional) Full error stack trace
        execution_id: (Optional) Unique execution identifier
    
    Returns:
        bool: True if logged successfully
    """
    try:
        timestamp = datetime.now()
        log_id = str(uuid.uuid4())
        
        # Console output with timestamp
        console_msg = f"[{timestamp.strftime('%Y-%m-%d %H:%M:%S')}] [{level:7s}] {notebook_name:30s} | {message}"
        if row_count is not None:
            console_msg += f" | rows: {row_count}"
        if execution_time is not None:
            console_msg += f" | time: {execution_time:.2f}s"
        
        print(console_msg)
        
        # Write to Delta table
        try:
            log_data = [(
                log_id,
                timestamp,
                notebook_name,
                level,
                message,
                row_count,
                execution_time,
                error_trace,
                workspace_id,
                user_name,
                execution_id
            )]
            
            log_schema = StructType([
                StructField("log_id", StringType(), True),
                StructField("timestamp", TimestampType(), True),
                StructField("notebook_name", StringType(), True),
                StructField("level", StringType(), True),
                StructField("message", StringType(), True),
                StructField("row_count", IntegerType(), True),
                StructField("execution_time_seconds", DoubleType(), True),
                StructField("error_trace", StringType(), True),
                StructField("workspace_id", StringType(), True),
                StructField("user_name", StringType(), True),
                StructField("execution_id", StringType(), True)
            ])
            
            log_df = spark.createDataFrame(log_data, schema=log_schema)
            log_df.write.format("delta").mode("append").saveAsTable(log_table_name)
        except Exception as e:
            # If Delta write fails, continue (logging to console already succeeded)
            print(f"  ⚠ Note: Could not write to log table: {str(e)}")
        
        return True
    
    except Exception as e:
        print(f"⚠ Error in logging: {str(e)}")
        return False


def log_start(notebook_name: str, log_table_name: str = "notebook_logs", execution_id: str = None) -> str:
    """
    Log the start of a notebook execution.
    
    Args:
        notebook_name: Name of the notebook
        log_table_name: Name of the log table
        execution_id: (Optional) Unique execution ID. If not provided, one is generated.
    
    Returns:
        str: The execution_id (for use in subsequent logs)
    """
    if execution_id is None:
        execution_id = str(uuid.uuid4())[:8]  # Short ID for readability
    
    log_event(
        level="INFO",
        message="Notebook execution started",
        notebook_name=notebook_name,
        log_table_name=log_table_name,
        execution_id=execution_id
    )
    return execution_id


def log_end(
    notebook_name: str,
    status: str,
    log_table_name: str = "notebook_logs",
    execution_id: str = None,
    execution_time: float = None,
    row_count: int = None
) -> bool:
    """
    Log the end of a notebook execution.
    
    Args:
        notebook_name: Name of the notebook
        status: Status of execution (SUCCESS, FAILED, PARTIAL)
        log_table_name: Name of the log table
        execution_id: Unique execution ID
        execution_time: Time taken in seconds
        row_count: Number of rows processed
    
    Returns:
        bool: True if logged successfully
    """
    message = f"Notebook execution {status}"
    
    level = "INFO" if status == "SUCCESS" else "ERROR"
    
    return log_event(
        level=level,
        message=message,
        notebook_name=notebook_name,
        log_table_name=log_table_name,
        row_count=row_count,
        execution_time=execution_time,
        execution_id=execution_id
    )


def log_error(
    notebook_name: str,
    error_message: str,
    log_table_name: str = "notebook_logs",
    execution_id: str = None,
    error_trace: str = None
) -> bool:
    """
    Log an error event.
    
    Args:
        notebook_name: Name of the notebook
        error_message: Error message
        log_table_name: Name of the log table
        execution_id: Unique execution ID
        error_trace: Full error stack trace
    
    Returns:
        bool: True if logged successfully
    """
    return log_event(
        level="ERROR",
        message=error_message,
        notebook_name=notebook_name,
        log_table_name=log_table_name,
        error_trace=error_trace,
        execution_id=execution_id
    )

# ==========================================

# ===== CELL 4: UTILITY FUNCTIONS =====
def query_logs(
    notebook_name: str = None,
    level: str = None,
    log_table_name: str = "notebook_logs",
    hours: int = 24
) -> DataFrame:
    """
    Query logs for a specific notebook or all notebooks.
    
    Args:
        notebook_name: (Optional) Filter by notebook name
        level: (Optional) Filter by log level (INFO, ERROR, WARNING)
        log_table_name: Name of the log table
        hours: Look back X hours (default: 24)
    
    Returns:
        DataFrame with matching logs
    """
    try:
        query = f"""
            SELECT * FROM {log_table_name}
            WHERE timestamp >= current_timestamp() - INTERVAL '{hours}' HOUR
        """
        
        if notebook_name:
            query += f" AND notebook_name = '{notebook_name}'"
        
        if level:
            query += f" AND level = '{level}'"
        
        query += " ORDER BY timestamp DESC"
        
        return spark.sql(query)
    
    except Exception as e:
        print(f"Error querying logs: {str(e)}")
        return None


def get_last_execution_status(
    notebook_name: str,
    log_table_name: str = "notebook_logs"
) -> dict:
    """
    Get the last execution status of a notebook.
    
    Args:
        notebook_name: Name of the notebook
        log_table_name: Name of the log table
    
    Returns:
        dict with status, execution_id, timestamp, row_count
    """
    try:
        df = spark.sql(f"""
            SELECT 
                message,
                level,
                execution_id,
                timestamp,
                row_count
            FROM {log_table_name}
            WHERE notebook_name = '{notebook_name}'
                AND message LIKE '%execution%'
            ORDER BY timestamp DESC
            LIMIT 1
        """)
        
        if df.count() == 0:
            return {"status": "UNKNOWN", "execution_id": None}
        
        row = df.collect()[0]
        status = "SUCCESS" if "SUCCESS" in row["message"].upper() else "FAILED"
        
        return {
            "status": status,
            "execution_id": row["execution_id"],
            "timestamp": row["timestamp"],
            "row_count": row["row_count"]
        }
    
    except Exception as e:
        print(f"Error getting execution status: {str(e)}")
        return {"status": "ERROR", "execution_id": None}

# ==========================================

print("✓ Logging utilities loaded successfully")
print(f"  Workspace ID: {workspace_id}")
print(f"  User: {user_name}")

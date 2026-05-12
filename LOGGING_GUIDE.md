# Logging Architecture Guide for Microsoft Fabric Notebooks

## Overview

This guide explains how the logging system works in your production notebook setup, how the components interact, and best practices for using it.

---

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                      Fabric Workspace                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Notebooks (transform, load, etc.)                         │   │
│  │                                                            │   │
│  │  Every notebook:                                           │   │
│  │  1. Loads _logging_utilities via %run                    │   │
│  │  2. Calls log_start() on execution                       │   │
│  │  3. Calls log_event() for key operations                 │   │
│  │  4. Calls log_end() on completion/error                 │   │
│  │                                                            │   │
│  └────────┬─────────────────────────────────────────────────┘   │
│           │                                                       │
│           │ Write logs via                                       │
│           │ spark.sql("INSERT INTO...")                         │
│           │                                                       │
│  ┌────────▼─────────────────────────────────────────────────┐   │
│  │ Shared Utility: _logging_utilities                        │   │
│  │                                                            │   │
│  │ Functions:                                                │   │
│  │  - log_event()         Write single log entry            │   │
│  │  - log_start()         Log notebook start                │   │
│  │  - log_end()           Log notebook completion           │   │
│  │  - log_error()         Log error with stack trace        │   │
│  │  - query_logs()        Query log history                 │   │
│  │  - get_last_status()   Check last execution status       │   │
│  │                                                            │   │
│  └────────┬─────────────────────────────────────────────────┘   │
│           │                                                       │
│           │ Read/Write via spark.sql()                         │
│           │                                                       │
│  ┌────────▼─────────────────────────────────────────────────┐   │
│  │ Delta Table: notebook_logs                               │   │
│  │                                                            │   │
│  │ Schema:                                                   │   │
│  │  - log_id (UUID)                                          │   │
│  │  - timestamp                                              │   │
│  │  - notebook_name                                          │   │
│  │  - level (INFO, WARNING, ERROR, DEBUG)                  │   │
│  │  - message                                                │   │
│  │  - row_count (optional)                                   │   │
│  │  - execution_time_seconds (optional)                      │   │
│  │  - error_trace (optional)                                 │   │
│  │  - execution_id (tracks single run)                       │   │
│  │  - workspace_id, user_name (audit)                        │   │
│  │                                                            │   │
│  └────────────────────────────────────────────────────────┘   │
│                                                                   │
│  ┌────────────────────────────────────────────────────────┐   │
│  │ Orchestrator: pipeline_orchestrator                    │   │
│  │                                                            │   │
│  │  Coordinates multiple notebooks and collects logs         │   │
│  │  Shows success/failure of entire pipeline                │   │
│  │                                                            │   │
│  └────────────────────────────────────────────────────────┘   │
│                                                                   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📊 How Logging Works - Step by Step

### 1. **Notebook Startup**

When a notebook like `02_transform_orders` runs, it executes these steps:

```python
# CELL 1: Load logging utilities (shared code)
%run "/Workspace/Notebooks/_logging_utilities"

# This loads functions:
# - log_event()
# - log_start()
# - log_end()
# - query_logs()
# - etc.
```

### 2. **Execution Start**

The notebook's `main()` function calls `log_start()`:

```python
def main(input_table, output_table):
    start_time = time.time()
    execution_id = log_start(NOTEBOOK_NAME, LOG_TABLE)
    # execution_id = "a1b2c3d4"  (short UUID for tracking)
    
    try:
        # ... actual work ...
```

**What happens:**
- A new UUID is generated (`execution_id`)
- An "INFO" log entry is written with:
  - `notebook_name`: "02_transform_orders"
  - `message`: "Notebook execution started"
  - `execution_id`: "a1b2c3d4"
  - `timestamp`: now
  - Written to `notebook_logs` table

### 3. **Key Operations**

During processing, the notebook logs important milestones:

```python
# Example from transformation
print("Step 3: Applying transformations...")
df = filter_active_orders(df, INACTIVE_STATUS)

# Inside filter_active_orders():
initial_count = df.count()  # 100,000
df_filtered = df.filter(...)
filtered_count = df_filtered.count()  # 95,000
removed_count = initial_count - filtered_count  # 5,000

print(f"  Filtered: {removed_count} inactive orders removed")
```

These are **console prints**, not logged to the table. This is intentional - we only log critical events to avoid table bloat.

However, you can add logging for important metrics:

```python
log_event(
    level="INFO",
    message="Filtered inactive orders",
    notebook_name=NOTEBOOK_NAME,
    log_table_name=LOG_TABLE,
    row_count=filtered_count,
    execution_id=execution_id
)
```

### 4. **Successful Completion**

When the notebook finishes:

```python
execution_time = time.time() - start_time

result = {
    "status": "SUCCESS",
    "rows_processed": output_row_count,
    "output_table": output_table,
    "execution_time_seconds": execution_time
}

log_end(
    notebook_name=NOTEBOOK_NAME,
    status="SUCCESS",
    log_table_name=LOG_TABLE,
    execution_id=execution_id,
    execution_time=execution_time,
    row_count=output_row_count
)

return result
```

**What happens:**
- Writes an "INFO" or "ERROR" log entry:
  - `message`: "Notebook execution SUCCESS" or "Notebook execution FAILED"
  - `execution_id`: "a1b2c3d4" (same as start)
  - `execution_time_seconds`: 23.45
  - `row_count`: 95000

### 5. **Error Handling**

If an error occurs:

```python
except Exception as e:
    execution_time = time.time() - start_time
    error_trace = traceback.format_exc()
    
    log_error(
        notebook_name=NOTEBOOK_NAME,
        error_message=str(e),
        log_table_name=LOG_TABLE,
        execution_id=execution_id,
        error_trace=error_trace
    )
    
    log_end(
        notebook_name=NOTEBOOK_NAME,
        status="FAILED",
        log_table_name=LOG_TABLE,
        execution_id=execution_id,
        execution_time=execution_time
    )
    
    raise  # Re-raise so pipeline sees failure
```

**What happens:**
- Writes an "ERROR" log entry with:
  - `message`: "Transformation failed: ..."
  - `error_trace`: Full Python stack trace
  - `execution_id`: "a1b2c3d4" (same as start)
- Writes a second log for end status
- Re-raises the exception so the DAG/orchestrator catches it

---

## 🔍 Log Table Schema

Your `notebook_logs` table looks like this:

| log_id | timestamp | notebook_name | level | message | row_count | execution_time_seconds | error_trace | workspace_id | user_name | execution_id |
|--------|-----------|---------------|-------|---------|-----------|------------------------|-------------|--------------|-----------|--------------|
| uuid1 | 2024-05-11 10:23:45 | 02_transform_orders | INFO | Notebook execution started | NULL | NULL | NULL | abc123 | user@company | a1b2c3d4 |
| uuid2 | 2024-05-11 10:24:08 | 02_transform_orders | INFO | Notebook execution SUCCESS | 95000 | 23.45 | NULL | abc123 | user@company | a1b2c3d4 |
| uuid3 | 2024-05-11 10:30:12 | 02_transform_orders | ERROR | Transformation failed: ... | NULL | NULL | Traceback... | abc123 | user@company | a1b2c3d5 |

**Key fields:**
- `execution_id`: Groups all logs from a single notebook run
- `timestamp`: When the event occurred
- `level`: Severity (INFO, WARNING, ERROR, DEBUG)
- `row_count`: Important metric - rows processed
- `execution_time_seconds`: Performance tracking
- `error_trace`: Full Python traceback for debugging

---

## 🎯 How Pipeline Orchestrator Uses Logs

The `pipeline_orchestrator` notebook coordinates multiple notebooks:

```python
pipeline_steps = [
    ("Extract Orders", "/Notebooks/01_extract_orders", PARAMS_1),
    ("Transform Orders", "/Notebooks/02_transform_orders", PARAMS_2),
    ("Load Analytics", "/Notebooks/03_load_analytics", PARAMS_3)
]

executor = PipelineExecutor("data_pipeline_orchestrator", LOG_TABLE)
success = executor.execute_sequence(pipeline_steps)
```

**What happens:**

1. **Orchestrator starts:**
   - Logs "Notebook execution started" for `data_pipeline_orchestrator`

2. **Each child notebook executes:**
   - Extract runs → logs with `execution_id: "extract123"`
   - Transform runs → logs with `execution_id: "transform456"`
   - Load runs → logs with `execution_id: "load789"`

3. **Orchestrator finishes:**
   - Logs "Notebook execution SUCCESS" or "FAILED"
   - Shows summary of all child executions

**Log flow:**

```
2024-05-11 10:00:00 | INFO  | data_pipeline_orchestrator | Started
2024-05-11 10:00:05 | INFO  | 01_extract_orders | Started
2024-05-11 10:00:15 | INFO  | 01_extract_orders | SUCCESS | 100000 rows
2024-05-11 10:00:20 | INFO  | 02_transform_orders | Started
2024-05-11 10:00:45 | INFO  | 02_transform_orders | SUCCESS | 95000 rows
2024-05-11 10:00:50 | INFO  | 03_load_analytics | Started
2024-05-11 10:01:00 | INFO  | 03_load_analytics | SUCCESS | 95000 rows
2024-05-11 10:01:05 | INFO  | data_pipeline_orchestrator | SUCCESS
```

---

## 🚀 Three Ways to View Logs

### Option 1: Query the Log Table Directly

```python
# In any notebook, after loading utilities:
%run "/Workspace/Notebooks/_logging_utilities"

# View all logs from last hour
logs = query_logs(
    notebook_name="02_transform_orders",
    log_table_name="notebook_logs",
    hours=1
)
logs.show(20, truncate=False)
```

### Option 2: Use the Built-In Utility Function

```python
# Get status of last execution
status = get_last_execution_status("02_transform_orders", "notebook_logs")
print(status)

# Output:
# {
#   'status': 'SUCCESS',
#   'execution_id': 'a1b2c3d4',
#   'timestamp': datetime(...),
#   'row_count': 95000
# }
```

### Option 3: Query from SQL Directly

```sql
-- In a SQL notebook or query cell

-- View all errors in last 24 hours
SELECT 
    timestamp,
    notebook_name,
    message,
    execution_id
FROM notebook_logs
WHERE level = 'ERROR'
  AND timestamp >= current_timestamp() - INTERVAL '24' HOUR
ORDER BY timestamp DESC;

-- View execution timeline for a pipeline
SELECT 
    notebook_name,
    MIN(timestamp) as start_time,
    MAX(timestamp) as end_time,
    ROUND((MAX(timestamp) - MIN(timestamp)) / 60.0, 2) as duration_minutes,
    ANY_VALUE(message) as status
FROM notebook_logs
WHERE execution_id IN (
    SELECT DISTINCT execution_id 
    FROM notebook_logs 
    WHERE notebook_name = 'data_pipeline_orchestrator'
    ORDER BY timestamp DESC LIMIT 1
)
GROUP BY notebook_name
ORDER BY start_time;
```

---

## 💡 Best Practices for Using Logs

### 1. **Always Log Start and End**

```python
def main():
    execution_id = log_start(NOTEBOOK_NAME, LOG_TABLE)
    try:
        # ... work ...
        log_end(NOTEBOOK_NAME, "SUCCESS", LOG_TABLE, execution_id, execution_time, row_count)
        return result
    except Exception as e:
        log_error(NOTEBOOK_NAME, str(e), LOG_TABLE, execution_id)
        log_end(NOTEBOOK_NAME, "FAILED", LOG_TABLE, execution_id, execution_time)
        raise
```

### 2. **Log Key Metrics**

```python
# Important transformations
output_count = df.count()
log_event(
    "INFO",
    f"Loaded customer data",
    NOTEBOOK_NAME,
    LOG_TABLE,
    row_count=output_count,
    execution_id=execution_id
)

# Data quality issues (as warnings, not errors)
null_count = df.filter(df.email.isNull()).count()
if null_count > 0:
    log_event(
        "WARNING",
        f"Found {null_count} records with missing email",
        NOTEBOOK_NAME,
        LOG_TABLE,
        row_count=null_count,
        execution_id=execution_id
    )
```

### 3. **Use execution_id for Tracking**

```python
# Same execution_id ties all logs from single notebook run together
# This allows you to query:
# "Show me all logs from a specific run of this notebook"

execution_id = log_start(NOTEBOOK_NAME, LOG_TABLE)

# Later in the notebook:
log_event("INFO", "Step 1 done", NOTEBOOK_NAME, LOG_TABLE, execution_id=execution_id)
log_event("INFO", "Step 2 done", NOTEBOOK_NAME, LOG_TABLE, execution_id=execution_id)

# Query all logs from this execution:
SELECT * FROM notebook_logs WHERE execution_id = 'a1b2c3d4'
```

### 4. **Don't Log Everything**

❌ **Too much logging:**
```python
for i, row in enumerate(data):
    log_event("DEBUG", f"Processing row {i}", NOTEBOOK_NAME, LOG_TABLE)  # 100K logs!
```

✅ **Right amount:**
```python
print(f"Processing {len(data)} rows")  # Log to console
log_event("INFO", f"Batch processing complete", NOTEBOOK_NAME, LOG_TABLE, 
          row_count=len(data))  # Log summary to table
```

### 5. **Monitor Execution Time**

```python
# Track slow notebooks
execution_time = time.time() - start_time
if execution_time > 300:  # More than 5 minutes
    log_event(
        "WARNING",
        "Notebook execution took longer than expected",
        NOTEBOOK_NAME,
        LOG_TABLE,
        execution_time=execution_time,
        execution_id=execution_id
    )
```

---

## 📈 Monitoring & Alerting Ideas

Once you have logs, you can build monitoring:

### Check for Failures

```sql
-- Notebooks that failed in last 24 hours
SELECT DISTINCT notebook_name, COUNT(*) as failure_count
FROM notebook_logs
WHERE level = 'ERROR'
  AND timestamp >= current_timestamp() - INTERVAL '24' HOUR
GROUP BY notebook_name
ORDER BY failure_count DESC;
```

### Track Performance

```sql
-- Average execution time by notebook
SELECT 
    notebook_name,
    ROUND(AVG(execution_time_seconds), 2) as avg_time_seconds,
    ROUND(MAX(execution_time_seconds), 2) as max_time_seconds,
    ROUND(MIN(execution_time_seconds), 2) as min_time_seconds
FROM notebook_logs
WHERE message LIKE '%SUCCESS%'
  AND timestamp >= current_timestamp() - INTERVAL '7' DAY
GROUP BY notebook_name
ORDER BY avg_time_seconds DESC;
```

### Monitor Data Volumes

```sql
-- Track rows processed per notebook
SELECT 
    notebook_name,
    DATE(timestamp) as execution_date,
    SUM(row_count) as total_rows_processed,
    COUNT(*) as execution_count
FROM notebook_logs
WHERE row_count IS NOT NULL
  AND timestamp >= current_timestamp() - INTERVAL '30' DAY
GROUP BY notebook_name, DATE(timestamp)
ORDER BY execution_date DESC, notebook_name;
```

---

## 🔧 Troubleshooting Common Issues

### Issue 1: Logs Not Appearing

**Problem:** Running notebook but logs aren't in the table

**Solution:**

```python
# Check if table exists
try:
    spark.sql("DESCRIBE TABLE notebook_logs")
    print("✓ Table exists")
except:
    print("✗ Table doesn't exist - creating it")
    initialize_log_table(LAKEHOUSE_NAME, "notebook_logs")

# Check if logging utilities loaded
try:
    %run "/Workspace/Notebooks/_logging_utilities"
    print("✓ Utilities loaded")
except Exception as e:
    print(f"✗ Failed to load: {str(e)}")
```

### Issue 2: Slow Performance

**Problem:** Logging is slowing down the notebook

**Solution:**

- The logging writes are async (batched), so they shouldn't impact performance much
- If you're logging too frequently, reduce log frequency:

```python
# Instead of logging every iteration:
for i in range(1000000):
    process_item(i)
    # log_event(...)  # DON'T do this

# Log once at the end:
final_count = processed_items.count()
log_event("INFO", f"Processed items", NOTEBOOK_NAME, LOG_TABLE, row_count=final_count)
```

### Issue 3: Missing Execution ID

**Problem:** Can't correlate logs from a single run

**Solution:**

```python
# Always capture and reuse execution_id
execution_id = log_start(NOTEBOOK_NAME, LOG_TABLE)

# Pass it to all log_event calls
log_event(..., execution_id=execution_id)
log_event(..., execution_id=execution_id)

# Then you can query a single execution:
SELECT * FROM notebook_logs WHERE execution_id = 'a1b2c3d4'
```

---

## 📝 Summary: Logging Workflow

1. **Notebook starts** → `log_start()` generates unique `execution_id`
2. **Key operations** → Optional `log_event()` calls with metrics
3. **Completion** → `log_end()` writes success/failure status
4. **Error** → `log_error()` captures stack trace
5. **All logs** → Written to `notebook_logs` Delta table
6. **Query logs** → Use SQL or utility functions to inspect
7. **Orchestrator** → Calls multiple notebooks, collects all logs

**Result:** Complete audit trail of all notebook executions with metrics, timing, and errors.

---

## Next Steps

1. **Create log table** (first run of a notebook does this automatically)
2. **Run sample notebooks** to generate some logs
3. **Query logs** using the SQL examples above
4. **Set up monitoring** queries to check for failures/performance
5. **Extend logging** as your team identifies metrics that matter

Questions? Check the sample notebooks for real implementation examples!

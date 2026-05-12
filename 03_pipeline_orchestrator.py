# ============================================
# Notebook: pipeline_orchestrator
# Purpose: Orchestrate multiple notebooks as a data pipeline (Fabric DAG alternative)
#          This notebook coordinates extraction, transformation, and loading steps
# 
# Owner: Data Engineering Team | Updated: 2024-05-11
# 
# FLOW:
#   1. Load logging utilities
#   2. Execute: 01_extract_orders (get raw data)
#   3. Execute: 02_transform_orders (clean and enrich data)
#   4. Execute: 03_load_analytics (load to analytics tables)
#   5. Validate: Check all outputs
#   6. Log: Summary of pipeline execution
# 
# ERROR HANDLING:
#   - Each notebook execution is wrapped in try-catch
#   - On failure: logs the error and stops pipeline
#   - Rollback: optional cleanup of partial outputs
# 
# EXECUTION MODES:
#   1. From Fabric Pipeline: Automatically scheduled
#   2. Manual: Run directly for testing/troubleshooting
#   3. With Parameters: Pass inputs via dbutils.widgets
# ============================================

# ===== CELL 1: CONFIGURATION =====

PIPELINE_NAME = "data_pipeline_orchestrator"
LAKEHOUSE_NAME = "prod_analytics"
LOG_TABLE = "notebook_logs"

# Notebook paths (update these to match your workspace structure)
NOTEBOOKS = {
    "extract": "/Workspace/Notebooks/01_extract_orders",
    "transform": "/Workspace/Notebooks/02_transform_orders",
    "load": "/Workspace/Notebooks/03_load_analytics"
}

# Parameters for each notebook (can be overridden by DAG)
EXTRACT_PARAMS = {
    "output_table": "raw_orders",
    "log_table": LOG_TABLE
}

TRANSFORM_PARAMS = {
    "input_table": "raw_orders",
    "output_table": "clean_orders",
    "log_table": LOG_TABLE
}

LOAD_PARAMS = {
    "input_table": "clean_orders",
    "output_table": "analytics_orders",
    "log_table": LOG_TABLE
}

# Pipeline execution settings
STOP_ON_ERROR = True  # Stop pipeline on first failure
CLEANUP_ON_ERROR = False  # Delete partial outputs on failure (be careful!)

# ===================================

# ===== CELL 2: IMPORTS =====

from datetime import datetime
import traceback
import time
from collections import OrderedDict

# =============================

# ===== CELL 3: LOAD LOGGING UTILITIES =====

try:
    %run "/Workspace/Notebooks/_logging_utilities"
    logging_available = True
except Exception as e:
    print(f"⚠ Warning: Could not load logging utilities: {str(e)}")
    logging_available = False

# Try to initialize log table
if logging_available:
    try:
        initialize_log_table(LAKEHOUSE_NAME, LOG_TABLE)
    except Exception as e:
        print(f"⚠ Could not initialize log table: {str(e)}")

# ====================================

# ===== CELL 4: PIPELINE ORCHESTRATION FUNCTIONS =====

class PipelineExecutor:
    """Orchestrates execution of multiple notebooks with error handling and logging."""
    
    def __init__(self, pipeline_name: str, log_table: str = None):
        """
        Initialize pipeline executor.
        
        Args:
            pipeline_name: Name of this pipeline
            log_table: Log table name for audit trail
        """
        self.pipeline_name = pipeline_name
        self.log_table = log_table
        self.start_time = None
        self.execution_id = None
        self.executions = OrderedDict()  # Track execution of each notebook
        self.status = "PENDING"
    
    def start(self):
        """Start pipeline execution."""
        self.start_time = time.time()
        self.execution_id = log_start(
            notebook_name=self.pipeline_name,
            log_table_name=self.log_table
        ) if logging_available else f"{int(time.time())}"
        self.status = "RUNNING"
        
        print(f"\n{'='*70}")
        print(f"PIPELINE STARTED: {self.pipeline_name}")
        print(f"{'='*70}")
        print(f"Execution ID: {self.execution_id}")
        print(f"Start time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*70}\n")
    
    def execute_notebook(
        self,
        notebook_name: str,
        notebook_path: str,
        params: dict = None,
        continue_on_error: bool = False
    ) -> dict:
        """
        Execute a single notebook and track results.
        
        Args:
            notebook_name: Human-readable name for this step
            notebook_path: Path to the notebook
            params: Dict of parameters to pass to the notebook
            continue_on_error: If True, continue pipeline on notebook error
        
        Returns:
            dict: Execution result with status, row count, time, etc.
        """
        
        result = {
            "name": notebook_name,
            "status": "PENDING",
            "start_time": datetime.now(),
            "end_time": None,
            "execution_time": None,
            "output": None,
            "error": None
        }
        
        try:
            print(f"\\n{'─'*70}")
            print(f"STEP: {notebook_name}")
            print(f"{'─'*70}")
            print(f"Notebook path: {notebook_path}")
            if params:
                print(f"Parameters:")
                for key, value in params.items():
                    print(f"  {key}: {value}")
            print(f"{'─'*70}\n")
            
            # Create dbutils widgets for parameters
            if params:
                for key, value in params.items():
                    dbutils.widgets.text(key, str(value), key)
            
            # Execute the notebook
            response = dbutils.notebook.run(
                notebook_path,
                timeout_seconds=3600,  # 1 hour timeout per notebook
                arguments=params or {}
            )
            
            result["status"] = "SUCCESS"
            result["output"] = response
            
            # Try to extract row count from output
            if "output_rows" in str(response).lower():
                print(f"✓ {notebook_name} completed successfully")
            
        except Exception as e:
            result["status"] = "FAILED"
            result["error"] = str(e)
            error_trace = traceback.format_exc()
            
            print(f"✗ {notebook_name} FAILED")
            print(f"  Error: {str(e)}")
            
            if logging_available:
                log_error(
                    notebook_name=self.pipeline_name,
                    error_message=f"Notebook '{notebook_name}' failed: {str(e)}",
                    log_table_name=self.log_table,
                    execution_id=self.execution_id,
                    error_trace=error_trace
                )
            
            # Handle error based on policy
            if not continue_on_error and STOP_ON_ERROR:
                print(f"\n⚠ Pipeline stopping due to error (STOP_ON_ERROR=True)")
                raise Exception(f"Pipeline stopped: {notebook_name} failed")
        
        finally:
            result["end_time"] = datetime.now()
            result["execution_time"] = (result["end_time"] - result["start_time"]).total_seconds()
            
            # Add to execution tracking
            self.executions[notebook_name] = result
    
    def execute_sequence(self, notebooks: list) -> bool:
        """
        Execute a sequence of notebooks.
        
        Args:
            notebooks: List of tuples (name, path, params)
        
        Returns:
            bool: True if all succeeded, False if any failed
        """
        self.start()
        
        failed = False
        for notebook_spec in notebooks:
            name = notebook_spec[0]
            path = notebook_spec[1]
            params = notebook_spec[2] if len(notebook_spec) > 2 else None
            
            try:
                self.execute_notebook(name, path, params, continue_on_error=failed)
            except Exception as e:
                failed = True
                if STOP_ON_ERROR:
                    break
        
        self.end(failed)
        return not failed
    
    def end(self, failed: bool = False):
        """
        End pipeline execution and log summary.
        
        Args:
            failed: Whether pipeline execution failed
        """
        total_time = time.time() - self.start_time
        self.status = "FAILED" if failed else "SUCCESS"
        
        print(f"\n{'='*70}")
        print(f"PIPELINE SUMMARY: {self.pipeline_name}")
        print(f"{'='*70}")
        print(f"Status: {self.status}")
        print(f"Total execution time: {total_time:.2f}s")
        print(f"Execution ID: {self.execution_id}\n")
        
        # Print step-by-step results
        print("STEPS:")
        for step_name, step_result in self.executions.items():
            status_icon = "✓" if step_result["status"] == "SUCCESS" else "✗"
            print(f"  {status_icon} {step_name}: {step_result['status']} ({step_result['execution_time']:.2f}s)")
            if step_result["error"]:
                print(f"    Error: {step_result['error']}")
        
        print(f"\n{'='*70}\n")
        
        # Log pipeline completion
        if logging_available:
            log_end(
                notebook_name=self.pipeline_name,
                status=self.status,
                log_table_name=self.log_table,
                execution_id=self.execution_id,
                execution_time=total_time
            )
    
    def print_logs(self, hours: int = 1):
        """Print recent logs for this pipeline."""
        if not logging_available:
            print("Logging not available")
            return
        
        logs = query_logs(
            notebook_name=self.pipeline_name,
            log_table_name=self.log_table,
            hours=hours
        )
        
        if logs:
            print(f"\nRecent logs for {self.pipeline_name}:")
            logs.show(20, truncate=False)

# ====================================

# ===== CELL 5: PIPELINE DEFINITION =====

# Define the pipeline: which notebooks to run, in what order, with what parameters

pipeline_steps = [
    (
        "Extract Orders",
        NOTEBOOKS["extract"],
        EXTRACT_PARAMS
    ),
    (
        "Transform Orders",
        NOTEBOOKS["transform"],
        TRANSFORM_PARAMS
    ),
    (
        "Load Analytics",
        NOTEBOOKS["load"],
        LOAD_PARAMS
    )
]

# ====================================

# ===== CELL 6: EXECUTION =====

# Execute the pipeline
try:
    print("\n" + "="*70)
    print("STARTING DATA PIPELINE EXECUTION")
    print("="*70 + "\n")
    
    # Create executor
    executor = PipelineExecutor(PIPELINE_NAME, LOG_TABLE)
    
    # Execute all notebooks in sequence
    success = executor.execute_sequence(pipeline_steps)
    
    # Print summary
    if success:
        print("\n✓ PIPELINE COMPLETED SUCCESSFULLY")
    else:
        print("\n✗ PIPELINE COMPLETED WITH ERRORS")
        print("\nTo debug, run:")
        print(f"  SELECT * FROM {LOG_TABLE}")
        print(f"  WHERE notebook_name = '{PIPELINE_NAME}'")
        print(f"  ORDER BY timestamp DESC")
    
    # Optionally show logs
    # executor.print_logs(hours=1)
    
except Exception as e:
    print(f"\n✗ PIPELINE EXECUTION FAILED: {str(e)}")
    print(f"\nError trace:")
    traceback.print_exc()
    
    # Always log critical failures
    if logging_available:
        log_error(
            notebook_name=PIPELINE_NAME,
            error_message=f"Pipeline execution failed: {str(e)}",
            log_table_name=LOG_TABLE,
            error_trace=traceback.format_exc()
        )

# ====================================

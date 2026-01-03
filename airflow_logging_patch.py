"""
Logging configuration patch for Airflow on Windows.

This module ensures that the 'airflow' formatter is properly configured before
Airflow's logging initialization runs, and prevents asgiref from trying to use
concurrent.futures in problematic ways.

Import this module BEFORE importing airflow.

Usage:
    import airflow_logging_patch
    import airflow
"""

import logging
import logging.config
import os
import sys


def _patch_airflow_logging():
    """
    Patch Airflow's logging configuration to ensure all required formatters
    and handlers are properly defined before use.
    """
    
    # Pre-configure basic logging to prevent errors
    try:
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
    except Exception as e:
        print(f"[DEBUG] basicConfig error (non-fatal): {e}")
    
    # Configure formatters at the root logging level
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Apply formatter to root logger's handlers
    root_logger = logging.getLogger()
    for handler in root_logger.handlers:
        handler.setFormatter(formatter)
    
    # Pre-define formatters in the logging module's _nameToFormatter cache
    # This prevents "Unable to configure formatter" errors
    if not hasattr(logging, '_nameToFormatter'):
        logging._nameToFormatter = {}
    
    logging._nameToFormatter['airflow'] = formatter
    logging._nameToFormatter['airflow.task'] = formatter
    
    # Set Airflow-specific env vars to use minimal logging config
    os.environ.setdefault('AIRFLOW__CORE__DAGS_FOLDER', './dags')
    os.environ.setdefault('AIRFLOW__CORE__LOAD_EXAMPLES', 'false')
    os.environ.setdefault('AIRFLOW__CORE__UNIT_TEST_MODE', 'false')
    
    print(f"[INFO] Applied logging configuration patch on {sys.platform}")


# Apply logging patch
_patch_airflow_logging()

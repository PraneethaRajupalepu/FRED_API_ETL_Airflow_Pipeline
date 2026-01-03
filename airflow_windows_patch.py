"""
Windows compatibility patch for Airflow.

This module patches os.register_at_fork to be a no-op on Windows where the function is unavailable,
and ensures concurrent.futures is properly registered in the concurrent package namespace.

Import this module BEFORE importing airflow to apply the patch.

Usage:
    import airflow_windows_patch  # Apply patch first
    import airflow               # Then import airflow
"""

import os
import sys


def _noop_register_at_fork(**kwargs):
    """No-op implementation of register_at_fork for platforms that don't support it (e.g., Windows)."""
    pass


# Fix concurrent.futures namespace FIRST - must import the submodule directly
def _fix_concurrent_futures_namespace():
    """
    Ensure concurrent.futures is registered in the concurrent package namespace.
    This must be done by importing it directly, not through the parent package.
    """
    try:
        # Import the submodule directly - this registers it in sys.modules
        import concurrent.futures
        # Now import the parent to trigger namespace registration
        import concurrent
        # Verify it's available
        _ = concurrent.futures
        print(f"[INFO] Fixed concurrent.futures namespace registration")
    except Exception as e:
        print(f"[WARNING] Failed to fix concurrent.futures: {e}")


# If os.register_at_fork doesn't exist, add a no-op version
if not hasattr(os, "register_at_fork"):
    os.register_at_fork = _noop_register_at_fork
    print(f"[INFO] Applied Windows compatibility patch: os.register_at_fork is now a no-op on {sys.platform}")

# Fix concurrent.futures before any Airflow imports
_fix_concurrent_futures_namespace()

"""
Test configuration file.
Centralized configuration for all test scripts.
"""

import os
from pathlib import Path

# ============================================================================
# WEBHOOK CONFIGURATION
# ============================================================================

# Microsoft Teams webhook URL for notifications
# Can be overridden by environment variable: TEST_WEBHOOK_URL
WEBHOOK_URL = os.getenv(
    "TEST_WEBHOOK_URL",
    "your-default-webhook-url-here"
)

# ============================================================================
# TIMEOUT CONFIGURATION
# ============================================================================

# Default timeout values for testing (in seconds)
TIMEOUT_SHORT = 2      # For quick tests
TIMEOUT_MEDIUM = 5     # For medium duration tests
TIMEOUT_LONG = 10      # For long-running tests

# ============================================================================
# PREFECT CONFIGURATION
# ============================================================================

# Prefect flow run base URL (for linking to Prefect UI)
PREFECT_FLOW_RUN_BASE_URL = os.getenv(
    "PREFECT_FLOW_RUN_URL",
    "http://localhost:4200/flow-runs/flow-run"
)

# ============================================================================
# TEST EXECUTION SETTINGS
# ============================================================================

# Enable/disable specific test categories
ENABLE_NOTIFICATION_TESTS = True
ENABLE_TIMEOUT_TESTS = True
ENABLE_ASYNC_TESTS = True

# Notification settings
NOTIFY_ON_SUCCESS = True   # Send success notifications in tests
NOTIFY_ON_FAILURE = True   # Send failure notifications in tests

# ============================================================================
# PATH CONFIGURATION
# ============================================================================

# Project root directory
PROJECT_ROOT = Path(__file__).parent.parent

# Source directory
SRC_DIR = PROJECT_ROOT / "src"

# Tests directory
TESTS_DIR = PROJECT_ROOT / "tests"

# Examples directory
EXAMPLES_DIR = PROJECT_ROOT / "examples"

# ============================================================================
# RETRY CONFIGURATION (for future use)
# ============================================================================

MAX_RETRIES = 3
RETRY_DELAY = 1  # seconds

# ============================================================================
# CACHE CONFIGURATION (for future use)
# ============================================================================

CACHE_DIR = PROJECT_ROOT / ".cache"
CACHE_TTL = 3600  # seconds (1 hour)

# ============================================================================
# METRICS CONFIGURATION (for future use)
# ============================================================================

METRICS_ENABLED = True
METRICS_DIR = PROJECT_ROOT / ".metrics"

# ============================================================================
# AUDIT CONFIGURATION (for future use)
# ============================================================================

AUDIT_ENABLED = True
AUDIT_LOG_FILE = PROJECT_ROOT / ".audit" / "audit.log"

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_webhook_url(primary: bool = True) -> str:
    """
    Get the appropriate webhook URL.
    
    Args:
        primary: If True, return primary webhook.
    
    Returns:
        Webhook URL string
    """
    return WEBHOOK_URL


def get_test_timeout(duration: str = "medium") -> int:
    """
    Get timeout value based on duration category.
    
    Args:
        duration: One of "short", "medium", "long"
    
    Returns:
        Timeout in seconds
    """
    timeouts = {
        "short": TIMEOUT_SHORT,
        "medium": TIMEOUT_MEDIUM,
        "long": TIMEOUT_LONG
    }
    return timeouts.get(duration.lower(), TIMEOUT_MEDIUM)


def setup_test_environment():
    """
    Set up test environment (create directories, etc.).
    Call this at the start of test suite.
    """
    # Create cache directory if it doesn't exist
    CACHE_DIR.mkdir(exist_ok=True)
    
    # Create metrics directory if it doesn't exist
    if METRICS_ENABLED:
        METRICS_DIR.mkdir(exist_ok=True)
    
    # Create audit directory if it doesn't exist
    if AUDIT_ENABLED:
        AUDIT_LOG_FILE.parent.mkdir(exist_ok=True)

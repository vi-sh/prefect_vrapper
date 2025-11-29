"""Test configuration for pytest."""

import pytest
import sys
from pathlib import Path

# Add src to path
src_path = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(src_path))

# Enable pytest-asyncio plugin
pytest_plugins = ('pytest_asyncio',)

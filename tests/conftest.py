"""Shared pytest configuration for DataExtraction B2B Platform."""

from __future__ import annotations

import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# Prevent tests from accidentally reading local developer .env credentials.
os.environ.setdefault("DEX_SKIP_DOTENV", "true")

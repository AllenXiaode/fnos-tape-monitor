"""Paths shared by tests; runtime code does not import this module."""
from pathlib import Path
import sys

PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
WEB_DIR = APP_DIR / "web"
VENDOR_DIR = WEB_DIR / "vendor"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

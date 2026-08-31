"""Import helper for running test files directly."""

from pathlib import Path
import sys


def ensure_project_root() -> None:
    root = Path(__file__).resolve().parents[1]
    root_s = str(root)
    if root_s not in sys.path:
        sys.path.insert(0, root_s)

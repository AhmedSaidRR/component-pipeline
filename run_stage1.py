"""Stage 1 entry point.

Run it from the project folder:   python run_stage1.py
It adds src/ to the import path for you, so no PYTHONPATH is needed on Windows.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from pipeline.runner import main  # noqa: E402  (import after sys.path change)

if __name__ == "__main__":
    sys.exit(main())

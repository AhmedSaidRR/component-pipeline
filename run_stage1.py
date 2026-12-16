"""Old name for the entry point. It now runs the stage 1 pipeline file."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from pipeline.runner import main  # noqa: E402

if __name__ == "__main__":
    print("note: run_stage1.py is now run_pipeline.py (same thing, --config picks the file)",
          flush=True)
    sys.exit(main(["--config", str(ROOT / "config" / "pipeline_stage1.json")]))

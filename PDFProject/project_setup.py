from pathlib import Path
import sys

def find_project_root(marker: str = "project_setup.py") -> Path:
    try:
        start = Path(__file__).resolve().parent   # normal .py script
    except NameError:
        start = Path.cwd().resolve()              # notebook
    for p in [start, *start.parents]:
        if (p / marker).exists():
            return p
    raise RuntimeError(f"Could not find '{marker}' above {start}")

PROJECT_ROOT = find_project_root()
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
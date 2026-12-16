import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
# Tests import the script as a module; the script uses the SDK in sdk/ (no install needed).
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "sdk"))

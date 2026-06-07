"""Make the project root importable so `import meterd` works under pytest."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import json
from pathlib import Path

PARITY_VECTORS = json.loads(
    (Path(__file__).parent / "parity_vectors.json").read_text(encoding="utf-8")
)

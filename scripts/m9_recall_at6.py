#!/usr/bin/env python3
"""Pooled recall@6. Reads only the points and packs JSONL paths passed on the command line.

No evaluation set is opened. A question that has points and no pack is an error and names that question.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from kafka_sre_rag.recall_at6 import main  # noqa: E402


if __name__ == "__main__":
    raise SystemExit(main())

"""Unit tests run without network access.

Setting these before any test imports sentence-transformers keeps the
embedding model from being downloaded (a unit test must never need it).
"""

import os

os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

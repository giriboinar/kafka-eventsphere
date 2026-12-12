"""Pytest fixtures: repo root on sys.path so `producers`/`consumers` import."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

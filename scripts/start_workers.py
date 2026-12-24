"""
scripts/start_workers.py
========================
Starts all 11 specialist workers in one process. Same as: python -m agents.specialists.worker --all
"""
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.argv = [sys.argv[0], "--all"]

from agents.specialists.worker import main

if __name__ == "__main__":
    main()

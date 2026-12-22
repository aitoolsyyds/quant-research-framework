from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from launch import configure, prior
configure(188611)
from run_wave5 import worker
worker()

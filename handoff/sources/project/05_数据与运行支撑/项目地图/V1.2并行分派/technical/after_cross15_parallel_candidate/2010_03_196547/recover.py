from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from launch import configure, prior
configure(196547)
from run_wave7 import worker
worker()

from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
import recover
recover.main(Path(__file__).resolve().parent)

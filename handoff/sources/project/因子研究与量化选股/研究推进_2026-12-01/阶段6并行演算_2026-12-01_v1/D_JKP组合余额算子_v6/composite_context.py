"""Reuse the accepted raw-vs-helper context without another financial engine."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'D_JKP共享余额算子_v5'))
from context_v5_1 import PurposeContext,merge

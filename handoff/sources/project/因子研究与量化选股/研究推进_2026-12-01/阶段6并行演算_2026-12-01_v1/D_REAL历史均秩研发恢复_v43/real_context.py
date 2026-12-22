"""Reuse frozen D42 real typed context; no origin/ID rewrite and no copied mathematics."""
from pathlib import Path
import importlib.util,sys
p=Path(__file__).resolve().parent.parent/'D_REAL历史均秩研发两项共享接入_v42/real_context.py'
s=importlib.util.spec_from_file_location('_D43_FROZEN_D42_CONTEXT',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
RealFinancialContext=m.RealFinancialContext
weighted_result=m.weighted_result
VERSION=m.VERSION
SPECS=m.SPECS
k=m.k
shared=m.shared

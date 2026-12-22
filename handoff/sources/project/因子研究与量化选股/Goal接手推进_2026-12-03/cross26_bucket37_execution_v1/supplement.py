"""Relocate only newly generated artifacts; frozen context/pins remain authoritative."""
from pathlib import Path
import importlib.util
HERE=Path(__file__).resolve().parent
FROZEN=HERE.parent/'cross26_bucket37_supplement_v1'
def load(name):
 spec=importlib.util.spec_from_file_location(name,FROZEN/'supplement.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m
_control=load('_bucket37_frozen_control');_execution=load('_bucket37_relocated_artifacts')
_execution.HERE=HERE
_execution.context=_control.context
# Preserve original function globals; only output HERE and context provider are rebound.
for _name in dir(_execution):
 if not _name.startswith('_') and _name!='HERE':globals()[_name]=getattr(_execution,_name)

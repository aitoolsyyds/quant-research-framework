"""Exact original QA functions, only HERE/EXEC private globals rebound; no check on import."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,hashlib
HERE=Path(__file__).resolve().parent
SOURCE=HERE.parent/'technical_27_2024_firstblock_qa_v1/qa.py'
SOURCE_SHA='5c9df795ff43c49061be80cd4ff585cdd68dc6766a145ac51e478a8f493a2755'
if hashlib.sha256(SOURCE.read_bytes()).hexdigest()!=SOURCE_SHA:raise ValueError('FROZEN_ORIGINAL_QA_SOURCE')
_spec=importlib.util.spec_from_file_location('_frozen_qa_v1_execution_v3',SOURCE)
_original=importlib.util.module_from_spec(_spec);sys.modules[_spec.name]=_original;_spec.loader.exec_module(_original)
_bound=dict(vars(_original),HERE=HERE,EXEC=HERE.parent/'technical_27_2024_firstblock_execution_v3')
for _name,_function in vars(_original).items():
    if isinstance(_function,FunctionType) and _function.__globals__ is vars(_original):
        _clone=FunctionType(_function.__code__,_bound,_function.__name__,_function.__defaults__,_function.__closure__);_clone.__kwdefaults__=_function.__kwdefaults__;_bound[_name]=_clone
static=_bound['static'];producer_chain=_bound['producer_chain'];main=_bound['main']
if __name__=='__main__':main()

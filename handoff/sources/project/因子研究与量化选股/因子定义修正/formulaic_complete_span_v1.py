"""Apply the registered full span to the three Formulaic slope branches."""
from functools import lru_cache
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

VERSION = 'FORMULAIC_SLOPE_BRANCH_COMPLETE_21_SESSIONS_v1'
SOURCES = {'FORMULAIC101:046','FORMULAIC101:049','FORMULAIC101:051'}
WINDOW = 21
STAGE = Path(__file__).resolve().parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'


@lru_cache(maxsize=1)
def _original_formula():
    path = STAGE/'C_共享时序算子扩展_v3/kernels.py'
    spec = spec_from_file_location('_formulaic_current_temporal_math', path)
    operator = module_from_spec(spec)
    spec.loader.exec_module(operator)
    return operator.formulaic_series


def calculate(source_id, context):
    if source_id not in SOURCES:
        raise ValueError('UNKNOWN_FORMULAIC_SLOPE_SOURCE')
    end = context.q['index']
    if end+1<WINDOW:
        return None, 'INSUFFICIENT_MINIMUM_HISTORY'
    closes = [context.get('close',i) for i in range(end-WINDOW+1,end+1)]
    if context.held:
        return None, 'HELD_TYPED_DEPENDENCY'
    if any(price is None for price in closes):
        return None, 'MISSING_REQUIRED_COMPLETE_SPAN'
    value = _original_formula()(source_id,closes)[-1]
    return (value,'VALID') if value is not None else (None,'SOURCE_DEFINED_UNDEFINED')

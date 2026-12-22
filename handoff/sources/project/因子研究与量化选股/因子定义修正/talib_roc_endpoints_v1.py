"""Current project route for the three TA-Lib close-ratio representations."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

VERSION = 'TALIB_CLOSE_RATIO_EXACT_ENDPOINTS_v1'
SOURCES = {'TALIB::ROCP','TALIB::ROCR','TALIB::ROCR100'}
PERIOD = 10
_KERNEL = Path(__file__).resolve().parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_共享价格计算组_v2/kernel.py'
_SPEC = spec_from_file_location('_talib_current_close_ratio_math', _KERNEL)
_OPERATOR = module_from_spec(_SPEC)
_SPEC.loader.exec_module(_OPERATOR)


def calculate(source_id, context):
    if source_id not in SOURCES:
        raise ValueError('UNKNOWN_CLOSE_RATIO_SOURCE')
    end = context.q['index']
    if end < PERIOD:
        return None, 'INSUFFICIENT_MINIMUM_HISTORY'
    endpoints = [context.get('close',i) for i in (end-PERIOD,end)]
    if context.held:
        return None, 'HELD_TYPED_DEPENDENCY'
    if any(value is None for value in endpoints):
        return None, 'MISSING_REQUIRED_ENDPOINT'
    result = _OPERATOR.compute(source_id.removeprefix('TALIB::'), endpoints, {'optInTimePeriod': PERIOD})
    return result, 'VALID'

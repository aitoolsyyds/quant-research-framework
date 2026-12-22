"""Current corrected research entry. Does not migrate or resume frozen jobs."""
from pathlib import Path
import json
import hashlib
import inspect
from che_corrections_v1 import calculate, calculate_jkp, SUPPORTED, JKP_CASH_AFFECTED, VERSION
import talib_roc_endpoints_v1 as close_ratios
import formulaic_complete_span_v1 as formulaic_span
import osap_cash_quality_v2 as cash_quality
import jkp_price_to_high_v2 as price_to_high
import qlib_extrema_v1 as extrema

P = Path(__file__).resolve().parent
STAGE = P.parent / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
DEFINITION_AUDIT = P.parent / '527指标最终验收'


def current_definition(source_id):
    ledger = json.loads((DEFINITION_AUDIT / '527逐项验收状态.json').read_text())
    receipt = ledger['definitions'][source_id]['definition_authority']
    raw = (DEFINITION_AUDIT / receipt['file']).read_bytes()
    if hashlib.sha256(raw).hexdigest() != receipt['sha256']:
        raise ValueError('VERIFIED_DEFINITION_EVIDENCE_DRIFT')
    return json.loads(raw)['definitions'][source_id]


def calculate_corrected(source_id, context, *, count=None, original_calculate=None):
    """Emit an explicitly new version; a frozen-version result is never relabeled.

    Native annual/month and point-in-time selection stays with the validated
    caller context. JKP receives the exact selected original operator callable.
    """
    if source_id == price_to_high.SOURCE:
        return price_to_high.calculate(**context)
    if source_id in extrema.FIELDS:
        return extrema.calculate_current_extrema(source_id, context)
    for route in (close_ratios,formulaic_span):
        if source_id in route.SOURCES:
            value, reason = route.calculate(source_id, context)
            status = 'HELD' if reason.startswith('HELD') else 'SOURCE_NULL' if value is None else 'FINITE'
            return {'source_id':source_id,'raw':value,'status':status,'reason':reason,
                    'project_version':route.VERSION,'formal_history_republication':False}
    version = VERSION
    if source_id in cash_quality.SOURCES:
        value = cash_quality.calculate(source_id, context)
        version = cash_quality.VERSION
    elif source_id in SUPPORTED:
        value = calculate(source_id, context)
    elif source_id in JKP_CASH_AFFECTED:
        if type(count) is not int or count < 1 or original_calculate is None:
            raise ValueError('SELECTED_JKP_OPERATOR_AND_CALENDAR_COUNT_REQUIRED')
        specs = json.loads((STAGE / 'D_财报155上下文缺失与合并修复_v31/specs.json').read_text())['records']
        pin = specs[source_id]['operator']
        actual = inspect.getsourcefile(original_calculate)
        if actual is None or Path(actual).resolve() != Path(pin['path']).resolve():
            raise ValueError('WRONG_SELECTED_ORIGINAL_OPERATOR')
        if hashlib.sha256(Path(actual).read_bytes()).hexdigest() != pin['sha256']:
            raise ValueError('SELECTED_ORIGINAL_OPERATOR_DRIFT')
        value = calculate_jkp(source_id, context, count, original_calculate)
    else:
        raise ValueError('SOURCE_NOT_IN_CORRECTED_DEFINITIONS')
    return {'source_id': source_id, 'raw': value, 'project_version': version,
            'compustat_exact_equivalence_claimed': False,
            'formal_history_republication': False}

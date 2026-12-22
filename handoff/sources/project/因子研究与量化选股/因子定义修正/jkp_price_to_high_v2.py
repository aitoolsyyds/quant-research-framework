"""Keep the last qualifying date even when its split-adjusted price is missing."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

SOURCE = 'JKP153:prc_highprc_252d'
VERSION = 'JKP_SPLIT_CLOSE_PRICE_HIGH_EXACT_LAST_SELECTED_v2'
BRIDGE = Path(__file__).resolve().parents[1] / (
    '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/'
    'C_REAL参考日期RF五项接入_v46/bridge.py'
)


def calculate(price, daily_reference, monthly_reference, sessions, *, test_only=False):
    """Use the original preparation and selection with the author's last-row null rule."""
    spec = spec_from_file_location('_jkp_price_to_high_research', BRIDGE)
    bridge = module_from_spec(spec)
    spec.loader.exec_module(bridge)
    runtime = bridge.Runtime()
    previous = runtime.c.price_to_high

    def price_to_high(base):
        last = max(base, key=lambda row: row['original_date'], default=None)
        if last is None or last['price'] is None:
            return None
        return previous(base)

    runtime.c.price_to_high = price_to_high
    result = runtime.prepare(price, daily_reference, monthly_reference, sessions,
                             test_only=test_only).calculate(SOURCE)
    for row in result['rows']:
        row['project_version'] = VERSION
        row['formal_history_republication'] = False
    return result

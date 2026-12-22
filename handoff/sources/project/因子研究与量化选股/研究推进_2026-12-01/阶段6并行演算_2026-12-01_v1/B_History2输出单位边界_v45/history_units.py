"""Two exact History output units; reuse B43's typed part protocol unchanged."""
from pathlib import Path
from copy import deepcopy
import importlib.util
import json

H = Path(__file__).resolve().parent
N = H.parent
VERSION = 'B45_HISTORY2_DECLARED_OUTPUT_UNIT_V1'
path = N/'B_财报162输出单位边界_v43/unit_boundary.py'
spec = importlib.util.spec_from_file_location('_B45_REUSE_B43', path)
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)


class HistoryUnitBoundary(base.UnitBoundary):
    def __init__(self, mapping):
        if mapping['version'] != VERSION or set(mapping['sources']) != {
                'OSAP:2026.10:MeanRankRevGrowth', 'OSAP:2026.10:RDAbility'}:
            raise ValueError('EXACT_HISTORY2_UNIT_MAPPING')
        self.sources = mapping['sources']
        self.keys = {(sid, native, component, '202012')
                     for sid, entry in self.sources.items()
                     for native in entry['targets'] for component in entry['components']}

    def correct(self, row):
        entry = self.sources[row['source_id']]
        if row['unit_basis'] not in {'ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT', entry['output_unit']}:
            raise ValueError('EXACT_HISTORY_UNIT_PLACEHOLDER_OR_DECLARED_UNIT')
        prepared = deepcopy(row)
        if prepared['unit_basis'] == 'ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT':
            # Adapt only the known old unit placeholder to B43's common validation protocol.
            prepared['unit_basis'] = 'BOUND_SOURCE_COMPONENT_UNITS'
        out = super().correct(prepared)
        if base.digest({k: v for k, v in row.items() if k != 'unit_basis'}) != base.digest({k: v for k, v in out.items() if k != 'unit_basis'}):
            raise ValueError('ONLY_UNIT_BASIS_MAY_CHANGE')
        return out


def load_mapping(path=None):
    return HistoryUnitBoundary(json.loads(Path(path or H/'unit_mapping.json').read_bytes()))

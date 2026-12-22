"""B44 + exact accepted History clock facade + B45 declared unit boundary, instance-local."""
from pathlib import Path
import hashlib
import importlib.util
import json
import sys

H = Path(__file__).resolve().parent
N = H.parent
VERSION = 'B46_FINAL_COMPOSITE_COMPUTATION_ENTRY_CANDIDATE_V1'


def pinned_module(name, pin, raw):
    if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
        raise ValueError('B46_EXACT_PUBLIC_PIN')
    spec = importlib.util.spec_from_file_location(name, pin['path'])
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, pin['path'], 'exec'), module.__dict__)
    return module


def load():
    bindings = json.loads((H/'bindings.json').read_bytes())
    pins = {Path(p['path']).name: p for p in bindings['public_pins']}
    buffers = {name: Path(pin['path']).read_bytes() for name, pin in pins.items()}
    for name, pin in pins.items():
        if len(buffers[name]) != pin['bytes'] or hashlib.sha256(buffers[name]).hexdigest() != pin['sha256']:
            raise ValueError('B46_PUBLIC_BINDING_DRIFT')
    base = pinned_module('_B46_ACCEPTED_B44', pins['entry.py'], buffers['entry.py'])
    units = pinned_module('_B46_ACCEPTED_B45', pins['history_units.py'], buffers['history_units.py'])
    candidate = pinned_module('_B46_ACCEPTED_CLOCKCOMPAT', pins['history_facade_clock_compat_candidate.py'], buffers['history_facade_clock_compat_candidate.py'])
    history_boundary = units.HistoryUnitBoundary(json.loads(buffers['unit_mapping.json']))

    class API(base.API):
        def __init__(self):
            super().__init__()
            beta = self._modules['beta_facade']
            beta_calculate = beta.calculate
            self.history_units = history_boundary
            self.history_clock_pin = pins['history_facade_clock_compat_candidate.py']
            self._modules['history_facade'] = candidate
            self._modules['family_adapters'].history_facade = candidate
            if self._modules['beta_facade'] is not beta or beta.calculate is not beta_calculate:
                raise ValueError('BETA_BINDING_MUST_REMAIN_ORIGINAL')

        def _normalize(self, q, rec, native, manifest, header, component, *, _dispatcher_rejection=False):
            row = super()._normalize(q, rec, native, manifest, header, component,
                                     _dispatcher_rejection=_dispatcher_rejection)
            if not _dispatcher_rejection and rec['batch_id'] == 'HISTORY2' and row['state'] != 'REJECTED':
                return self.history_units.correct(row)
            return row

        def calculate_real(self, requests, context_factory, scope_manifest):
            rows, receipt = super().calculate_real(requests, context_factory, scope_manifest)
            return rows, dict(receipt, composite_entry_version=VERSION,
                              composite_entry_pins=bindings['public_pins'],
                              history_clockcompat_sha256=self.history_clock_pin['sha256'],
                              history_unit_boundary='B45_HISTORY2_DECLARED_OUTPUT_UNIT_V1')

    return API()

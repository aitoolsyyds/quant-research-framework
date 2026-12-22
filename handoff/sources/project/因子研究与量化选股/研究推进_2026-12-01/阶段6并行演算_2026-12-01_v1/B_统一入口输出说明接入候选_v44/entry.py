"""Versioned D46 call wrapper; only MONTH/FISCAL output metadata is adapted."""
from pathlib import Path
from contextlib import contextmanager
from copy import copy, deepcopy
import hashlib
import importlib.util
import json
import sys
import threading

H = Path(__file__).resolve().parent
N = H.parent
D = N / 'D_REAL统一计算入口_v46'
VERSION = 'B44_D46_METADATA_ENTRY_CANDIDATE_V1'
LOCK = threading.RLock()
ALIASES = ('support', 'family_adapters', 'history_facade', 'beta_facade')


@contextmanager
def aliases(modules):
    with LOCK:
        oldpath = sys.path[:]
        saved = {k: sys.modules.pop(k, None) for k in ALIASES}
        sys.path.insert(0, str(D))
        sys.modules.update(modules)
        try:
            yield
        finally:
            sys.path[:] = oldpath
            for k, old in saved.items():
                if old is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = old


class API:
    def __init__(self):
        self.bindings = json.loads((H/'bindings.json').read_bytes())
        self.public = {}
        for pin in self.bindings['public_pins']:
            path = Path(pin['path'])
            raw = path.read_bytes()
            if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
                raise ValueError('B44_PUBLIC_BINDING_DRIFT:' + str(path))
            self.public[str(path)] = raw
        month_module = self.module('_B44_MONTH_BOUNDARY', N/'B_MONTH56输出说明修正_v41/output_metadata.py')
        fiscal_module = self.module('_B44_FISCAL_BOUNDARY', N/'B_财报162输出单位边界_v43/unit_boundary.py')
        self.month = month_module.Boundary(json.loads(self.public[str(N/'B_MONTH56输出说明修正_v41/metadata_mapping.json')]))
        self.fiscal = fiscal_module.UnitBoundary(json.loads(self.public[str(N/'B_财报162输出单位边界_v43/unit_mapping.json')]))
        base_catalog = json.loads(self.public[str(D/'catalog.json')])
        self._catalog = self.month.catalog_copy(base_catalog)
        if any(base_catalog['records'][s] != self._catalog['records'][s]
               for s in base_catalog['records'] if s not in self.month.sources):
            raise ValueError('NONMONTH_CATALOG_CHANGED')
        modules = {}
        with aliases(modules):
            support = self.module('_B44_D46_SUPPORT', D/'support.py')
            # New module-local catalog reference only; no old file or shared module is patched.
            support.catalog = lambda: self._catalog
            modules['support'] = support
            sys.modules['support'] = support
            for name in ['history_facade', 'beta_facade', 'family_adapters']:
                mod = self.module('_B44_D46_' + name, D/(name+'.py'))
                modules[name] = mod
                sys.modules[name] = mod
            dispatcher = self.module('_B44_D46_DISPATCHER', D/'dispatcher.py')
        self._modules = modules
        self._dispatcher = dispatcher
        self._original_normalize = dispatcher.normalize
        dispatcher.normalize = self._normalize
        self.digest = support.digest

    def module(self, name, path):
        path = Path(path)
        raw = self.public[str(path)]
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        exec(compile(raw, str(path), 'exec'), module.__dict__)
        return module

    def _normalize(self, q, rec, native, manifest, header, component, *, _dispatcher_rejection=False):
        original = self._original_normalize
        if _dispatcher_rejection:
            # Retain D46's trusted, explicit keyword path; never infer it from worker fields.
            return original(q, rec, native, manifest, header, component, _dispatcher_rejection=True)
        if '_d46_metadata_only_rejection' in native:
            return original(q, rec, native, manifest, header, component)
        if rec['batch_id'] == 'MONTH56':
            try:
                fixed = self.month.native(native)
            except (ValueError, KeyError, TypeError) as error:
                # Wrong native binding is rejected by the original checker, not repaired as an alias.
                row = original(q, rec, native, manifest, header, component)
                return self._metadata_rejection(row, error)
            row = original(q, rec, fixed, manifest, header, component)
            if row['state'] == 'REJECTED':
                return row
            return self.month.feature(row, native=fixed)
        row = original(q, rec, native, manifest, header, component)
        if rec['batch_id'] == 'FISCAL162' and row['state'] != 'REJECTED':
            boundary = self.fiscal
            if manifest['origin'] == 'ARTIFICIAL_SYNTHETIC':
                # B36's actual ARTIFICIAL constructor requires a distinct ARTIFICIAL namespace.
                # Admit only this validated call's synthetic IDs, in an ephemeral key set.
                if row['origin'] != 'ARTIFICIAL' or not all(p.startswith('ARTIFICIAL:') for p in q['security_ids']):
                    raise ValueError('EXPLICIT_SEPARATE_ARTIFICIAL_FISCAL_IDS')
                boundary = copy(boundary)
                boundary.keys = boundary.keys | {(q['source_id'], p, component, q['score_period']) for p in q['security_ids']}
            try:
                return boundary.correct(row)
            except (ValueError, KeyError, TypeError) as error:
                return self._metadata_rejection(row, error)
        return row

    @staticmethod
    def _metadata_rejection(row, error):
        if row['state'] == 'REJECTED':
            return row
        out = deepcopy(row)
        out.update(raw_value=None, raw_exact=None, state='REJECTED',
                   reason_codes=list(row['reason_codes'])+['OUTPUT_METADATA_CONTRACT:'+str(error)])
        return out

    def catalog(self):
        return deepcopy(self._catalog)

    def header(self, *args, **kwargs):
        return self._dispatcher.header(*args, **kwargs)

    def scope(self, *args, **kwargs):
        return self._dispatcher.scope(*args, **kwargs)

    def request(self, *args, **kwargs):
        return self._dispatcher.request(*args, **kwargs)

    def calculate_real(self, requests, context_factory, scope_manifest):
        with aliases(self._modules):
            rows, receipt = self._dispatcher.calculate_real(requests, context_factory, scope_manifest)
        receipt = dict(receipt, metadata_entry_version=VERSION,
                       metadata_entry_pins=self.bindings['public_pins'],
                       original_dispatcher_version=self._dispatcher.VERSION,
                       metadata_only_adaptation=True)
        return rows, receipt

    def in_memory_factory(self, headers, builders, payloads):
        return self._modules['family_adapters'].InMemoryContextFactory(headers, builders, payloads)


def load():
    return API()

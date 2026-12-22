"""Eight fixed-scope supply builders. No factor formula, runner, or implicit source I/O."""
from pathlib import Path
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime
import ast
import bisect
import csv
import gzip
import hashlib
import importlib.util
import io
import json
import math
import pickle
import sys

H = Path(__file__).resolve().parent
N = H.parent
ALIASES = ('runtime', 'bridge', 'real_context', 'context', 'component', 'api',
           'active_input', 'asof_input', 'consumer', 'dependencies', 'native',
           'stable_project', 'stable_fosc', 'interval_export', 'phase_domain_v19')


@contextmanager
def import_scope(folder):
    paths = sys.path[:]
    saved = {name: sys.modules.pop(name, None) for name in ALIASES}
    sys.path.insert(0, str(folder))
    try:
        yield
    finally:
        sys.path[:] = paths
        for name, old in saved.items():
            if old is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = old


def public_module(name, path):
    """Called only during explicit prepare; importing this factory does not invoke it."""
    path = Path(path)
    if path.suffix != '.py' or path.name.startswith(('run_', 'single_process')):
        raise ValueError('PUBLIC_COMPONENT_NOT_RUNNER')
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def validate_supply_manifest(delivery, supply, expected):
    names = {'monthly_cells.parquet', 'native_counts.parquet', 'monthly_common_context.json'}
    if set(supply['artifacts']) != names:
        raise ValueError('EXACT_THREE_SIDECAR_NAMES_NO_PATHS')
    files = {r['relative_path']: r for r in delivery['files']}
    for name in names:
        a, b, c = supply['artifacts'][name], files[name], expected[name]
        if (a['bytes'], a['sha256']) != (b['bytes'], b['sha256']) or (a['bytes'], a['sha256']) != (c['bytes'], c['sha256']):
            raise ValueError('FROZEN_SIDECAR_ARTIFACT_PIN')


def validate_monthly_common(common, expected_ids, source_refs):
    months = [f'{(2017*12+10+t)//12:04}{(2017*12+10+t)%12+1:02}' for t in range(38)]
    ids = common['native_axis']
    if len(ids) != len(set(ids)) or set(ids) != set(expected_ids):
        raise ValueError('FIXED_MONTHLY_NATIVE_IDS')
    if [r['period_id'] for r in common['calendar']] != months:
        raise ValueError('EXACT_CONTIGUOUS_201711_202012_AXIS')
    s = common['schedule']
    if s['period_id'] != '202012' or s['asof_index'] != 37 or s['output_ids'] != ids:
        raise ValueError('ENDPOINT37_MONTHLY_SCHEDULE')
    if datetime.fromisoformat(s['signal_available_at']) != datetime.fromisoformat('2021-01-04T21:00:00+00:00'):
        raise ValueError('FIXED_MONTHLY_SIGNAL')
    if common['source_refs'] != source_refs:
        raise ValueError('EXACT_MONTHLY_COMMON_SOURCE_REFS')


def endpoint_count(provider):
    def count(native_id, t):
        if type(t) is not int or t != 37:
            raise ValueError('FIXED_202012_COUNT_ENDPOINT37_ONLY')
        return provider(native_id, t)
    return count


def restore_daily_schedule(axes, family):
    endpoint = '2020-12-31'
    if family['scope']['daily_observation_endpoint'] != endpoint or family['scope']['period'] != '202012':
        raise ValueError('FIXED_DYNAMIC_OBSERVATION_SCOPE')
    schedules = axes['schedule']
    if type(schedules) is not dict or set(schedules) != {endpoint}:
        raise ValueError('EXACT_SINGLE_DAILY_SCHEDULE_20201231')
    schedule = schedules[endpoint]
    calendar = axes['calendar']
    if not calendar or calendar[-1]['period_id'] != endpoint:
        raise ValueError('DAILY_ENDPOINT_CALENDAR')
    if schedule['period_id'] != endpoint or type(schedule['asof_index']) is not int or schedule['asof_index'] != len(calendar)-1:
        raise ValueError('DAILY_SCHEDULE_INNER_PERIOD_LAST_INDEX')
    signal = datetime.fromisoformat(schedule['signal_available_at'])
    expected_signal = datetime.fromisoformat(family['scope']['monthly_decision'])
    if expected_signal != datetime.fromisoformat('2021-01-04T21:00:00+00:00'):
        raise ValueError('FIXED_DYNAMIC_MONTHLY_DECISION')
    if signal.tzinfo is None or expected_signal.tzinfo is None or signal != expected_signal:
        raise ValueError('DAILY_SCHEDULE_FIXED_SIGNAL')
    known = datetime.fromisoformat(schedule['eligibility_known_at'])
    endpoint_close = datetime.fromisoformat(calendar[-1]['close_at'])
    if known.tzinfo is None or endpoint_close.tzinfo is None or known != endpoint_close or known > signal:
        raise ValueError('DAILY_SCHEDULE_ELIGIBILITY_CLOCK')
    binding = family['header_binding']
    expected_ids = binding['output_ids_by_source'].get('FORMULAIC101:033', binding['output_ids'])
    ids = schedule['output_ids']
    if len(ids) != len(set(ids)) or len(ids) != len(expected_ids) or set(ids) != set(expected_ids) or not set(ids) <= set(axes['native_axis']):
        raise ValueError('DAILY_SCHEDULE_COMPLETE_OUTPUT_SCOPE')
    return schedule


def aware_beta_reference(value):
    if type(value) is not str:
        raise ValueError('BETA_REFERENCE_ISO_STRING_REQUIRED')
    clock = datetime.fromisoformat(value)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise ValueError('BETA_AWARE_REFERENCE_REQUIRED')
    return clock


class SupplyStore:
    """Caller supplies authorized bytes once; this class has no source-open operation."""
    def __init__(self, plan):
        self.pins = {}
        for family in plan['families'].values():
            for pin in family['inputs']:
                old = self.pins.setdefault(pin['path'], pin)
                if (old['bytes'], old['sha256']) != (pin['bytes'], pin['sha256']):
                    raise ValueError('SHARED_INPUT_PIN_CONFLICT')
        self.buffers = {}
        self.decoded = {}

    def supply(self, path, raw):
        pin = self.pins[str(path)]
        if type(raw) is not bytes:
            raise ValueError('EXPLICIT_IMMUTABLE_BYTES')
        if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
            raise ValueError('INPUT_PIN_DRIFT')
        key = str(path)
        if key in self.buffers:
            if self.buffers[key] is not raw:
                raise ValueError('REUSE_SHARED_BUFFER_NO_SECOND_SUPPLY')
            return
        self.buffers[key] = raw

    def value(self, pin):
        path = pin['path']
        raw = self.buffers[path]  # Missing supply fails; never opens a file to repair it.
        if path not in self.decoded:
            if path.endswith('.parquet'):
                import pyarrow as pa
                import pyarrow.parquet as pq
                pa.set_cpu_count(2)
                pa.set_io_thread_count(2)
                self.decoded[path] = pq.read_table(pa.BufferReader(raw)).to_pylist()
            elif path.endswith('.npz'):
                import numpy as np
                with np.load(io.BytesIO(raw), allow_pickle=False) as data:
                    self.decoded[path] = {key: data[key].copy() for key in data.files}
            elif path.endswith('.json'):
                self.decoded[path] = json.loads(raw)
            elif path.endswith('.csv'):
                self.decoded[path] = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
            else:
                # Calendar/public archives and exact trusted checkpoint stay immutable bytes.
                self.decoded[path] = raw
        return self.decoded[path]


class ContextFactory:
    def __init__(self, plan, api, store=None, loader=public_module):
        if plan['source_count'] != 527 or plan['denominator'] != 533 or len(plan['skip6']) != 6:
            raise ValueError('EXACT527_PLUS_SKIP6_SCOPE')
        self.plan = plan
        self.api = api
        self.store = store or SupplyStore(plan)
        self.loader = loader
        self.prepared = {}
        self.prepare_counts = {}
        self.sidecar_metadata_checked = False

    def check_sidecar_metadata(self):
        if self.sidecar_metadata_checked:
            return
        objects = {}
        for name, pin in self.plan['B38_control_pins'].items():
            raw = Path(pin['path']).read_bytes()
            if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
                raise ValueError('FROZEN_B38_CONTROL_MANIFEST_PIN')
            objects[name] = json.loads(raw)
        validate_supply_manifest(objects['delivery'], objects['supply'], self.plan['B38_artifact_pins'])
        self.sidecar_metadata_checked = True

    def preflight(self):
        """Metadata/stat only. No data hashing, decoding, module initialization, or formula."""
        self.check_sidecar_metadata()
        seen = set()
        for family in self.plan['families'].values():
            if len(family['source_ids']) != family['count'] or seen.intersection(family['source_ids']):
                raise ValueError('SOURCE_PARTITION')
            seen.update(family['source_ids'])
            for pin in family['inputs']:
                st = Path(pin['path']).stat()
                if st.st_size != pin['bytes']:
                    raise ValueError('INPUT_STAT_DRIFT:' + pin['path'])
        if len(seen) != 527:
            raise ValueError('EXACT_SOURCE_UNION')
        return dict(sources=527, families=8, source_body_reads=0, factor_calls=0)

    def payload(self, batch):
        if batch == 'DYNAMIC34':
            self.check_sidecar_metadata()
        family = self.plan['families'][batch]
        return dict(data_origin='REAL', supply_version=self.plan['version'], batch=batch,
                    scope=family['scope'],
                    inputs=[dict(path=pin['path'], sha256=pin['sha256'],
                                 data=self.store.value(pin)) for pin in family['inputs']])

    def fingerprint(self, batch):
        return self.api.digest(self.payload(batch))

    def describe(self, batch):
        family = self.plan['families'][batch]
        binding = family['header_binding']
        return self.api.header(batch, binding['output_ids'], origin='REAL',
                               input_hash=self.fingerprint(batch),
                               reference_manifest=binding['reference_manifest'],
                               output_ids_by_source=deepcopy(binding['output_ids_by_source']))

    def prepared_fingerprint(self, batch, objects):
        if objects is not self.prepared[batch] or objects['_d46_input_origin'] != 'REAL':
            raise ValueError('EXACT_PREPARED_INSTANCE_ORIGIN')
        return self.api.digest(objects['_d46_prepared_payload'])

    def prepare(self, batch):
        if batch in self.prepared:
            return self.prepared[batch]
        family = self.plan['families'][batch]
        payload = self.payload(batch)
        with import_scope(Path(family['entry']).parent):
            module = None if batch == 'DYNAMIC34' else self.loader('_B39_' + batch, family['entry'])
            objects = getattr(self, '_prepare_' + batch)(module, family)
        objects.update(_d46_input_origin='REAL', _d46_prepared_payload=payload)
        self.prepared[batch] = objects
        self.prepare_counts[batch] = self.prepare_counts.get(batch, 0) + 1
        return objects

    def release(self, batch):
        """Release a heavy prepared family; shared input buffers remain explicit caller-owned."""
        self.prepared.pop(batch, None)
        paths = {r['path'] for r in self.plan['families'][batch]['inputs']}
        used = {r['path'] for b in self.prepared for r in self.plan['families'][b]['inputs']}
        for path in paths - used:
            self.store.decoded.pop(path, None)

    def values(self, family):
        return [(pin, self.store.value(pin)) for pin in family['inputs']]

    def named(self, family, name):
        values = [self.store.value(pin) for pin in family['inputs'] if Path(pin['path']).name == name]
        if len(values) != 1:
            raise ValueError('EXACT_NAMED_INPUT:' + name)
        return values[0]

    def _prepare_PRICE265(self, module, family):
        runtime = module.Runtime()
        records = self.values(family)[0][1]
        return dict(module=module, runtime=runtime, context=runtime.context(records, test_only=False))

    def _prepare_MONTH56(self, module, family):
        runtime = module.Engine()
        runtime.prepare(self.named(family, 'OHLCV_grid_REAL.parquet'),
                        self.named(family, 'long_closeadj_observed_REAL.parquet'), test_only=False)
        return dict(module=module, runtime=runtime)

    def _prepare_REFERENCE5(self, module, family):
        runtime = module.Runtime()
        ff, monthly, sessions = runtime.parse(
            self.named(family, 'F-F_Research_Data_Factors_daily_CSV.zip'),
            self.named(family, 'F-F_Research_Data_Factors_CSV.zip'),
            self.named(family, 'XNAS_alias_schedule_1971_2026.csv.gz'))
        runtime.prepare(self.named(family, 'OHLCV_grid_REAL.parquet'), ff, monthly, sessions, test_only=False)
        return dict(module=module, runtime=runtime)

    def _prepare_AGEFAM2(self, module, family):
        qualification = self.named(family, 'qualification_context.json')
        pin = next(r for r in family['inputs'] if Path(r['path']).name == 'qualification_context.json')
        return dict(module=module, rows=self.named(family, 'age_fam_context_REAL.parquet'),
                    targets=qualification['members'], month='2020-12',
                    clock=datetime.fromisoformat(family['scope']['signal']), qualification_locator=pin)

    def _prepare_DYNAMIC34(self, module, family):
        # The native033 module imports runtime; bind that exact instance while constructing.
        runtime_module = self.loader('_B39_DYNAMIC_RUNTIME', N/'C_REAL动态截面34接入_v47/runtime.py')
        sys.modules['runtime'] = runtime_module
        module = self.loader('_B39_DYNAMIC_NATIVE033', family['entry'])
        runtime = module.NativeRuntime()
        pairs = self.values(family)
        axes = next(v for p, v in pairs if p.get('phase') == 'daily' and p['path'].endswith('.json'))
        arrays = next(v for p, v in pairs if p.get('phase') == 'daily' and p['path'].endswith('.npz'))
        native_ids = arrays['native_ids'].tolist()
        if ['SHARADAR:'+str(int(p)) for p in native_ids] != axes['native_axis']:
            raise ValueError('DYNAMIC_MATRIX_NATIVE_AXIS_ALIGNMENT')
        shape = len(native_ids), len(axes['calendar'])
        if any(arrays[k].shape != shape for k in ['ordinals','field_issue_mask','bad_clock','common_unit_ready','open','high','low','close','volume']):
            raise ValueError('DYNAMIC_MATRIX_CALENDAR_SHAPE')
        daily = runtime_module.RealContext(axes['native_axis'], axes['calendar'], axes['pools'],
                                           restore_daily_schedule(axes, family), 'daily', snapshots=[self.plan['snapshot']],
                                           input_refs=[dict(path=p['path'], sha256=p['sha256']) for p in axes['source_readset']])
        # Extract the original data leaf closure verbatim, not a new factor or quality algorithm.
        source = Path(self.plan['dynamic_loader_path']).read_text()
        tree = ast.parse(source)
        daily_fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'daily')
        leaf = next(n for n in daily_fn.body if isinstance(n, ast.FunctionDef) and n.name == 'leaf')
        env = dict(index={int(pid): i for i, pid in enumerate(native_ids)},
                   ordinals=arrays['ordinals'], masks=arrays['field_issue_mask'],
                   badclock=arrays['bad_clock'], unit=arrays['common_unit_ready'],
                   values={f: arrays[f] for f in ['open','high','low','close','volume']},
                   cal=axes['calendar'], math=math,
                   MASKS=dict(open=897, high=898, low=900, close=776, volume=784))
        exec(compile(ast.Module(body=[leaf], type_ignores=[]), self.plan['dynamic_loader_path'], 'exec'), env)
        daily.leaf_provider = env['leaf']
        sidecar = self.loader('_B39_B38_READER', N/'B_动态月度两项供给侧表_v38/sidecar_reader.py')
        common = self.named(family, 'monthly_common_context.json')
        expected = family['header_binding']['output_ids_by_source'].get('OSAP:2026.10:MomRev', family['header_binding']['output_ids'])
        validate_monthly_common(common, expected, self.plan['dynamic_monthly_source_refs'])
        monthly = runtime_module.RealContext(common['native_axis'], common['calendar'], common['pools'],
                                             common['schedule'], 'monthly', snapshots=common['snapshots'],
                                             input_refs=common['source_refs'])
        supply = sidecar.MonthlySupply(self.named(family, 'monthly_cells.parquet'),
                                       self.named(family, 'native_counts.parquet'), common)
        supply.bind(monthly)
        monthly.count_provider = endpoint_count(monthly.count_provider)
        return dict(module=module, runtime=runtime, contexts=dict(daily=daily, monthly=monthly))

    def _prepare_FISCAL162(self, module, family):
        values = self.values(family)
        selected = self.named(family, 'input_contexts.json')
        rows = [row for pin, data in values if pin['role'] == 'FISCAL_RAW_REPORT_CATALOG' for row in data]
        fields = self.plan['fiscal_fields']
        sessions = sorted((date.fromisoformat(r['session_date']), r['close'])
                          for r in self.named(family, 'sessions.csv'))
        master = self.named(family, 'security_master_selected.csv')
        targets = family['scope']['ids']
        identities = {}
        contexts = {}
        for pid in targets:
            sid = 'SHARADAR:' + str(pid)
            matches = [r for r in master if r['security_id'] == sid]
            if len(matches) != 1 or matches[0]['currency'] != 'USD':
                raise ValueError('ACCEPTED_NATIVE_CURRENCY_CONTEXT')
            identities[sid] = dict(currency=matches[0]['currency'], entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')
            own = [r for r in rows if r['native_security_id'] == pid]
            cells = [r for c in selected if c['security_id'] == sid
                     for r in c['facts'] + c['unclocked_candidates']]
            if any(c['decision_at'] != family['scope']['signal'] for c in selected if c['security_id'] == sid):
                raise ValueError('SELECTED_CONTEXT_CLOCK')
            contexts[sid] = module.SelectedFiscalContext(sid, own, cells, fields, sessions, 'REAL')
        meta = dict(origin='REAL', identities=identities, field_contracts=self.plan['fiscal_field_contracts'],
                    accounting=dict(ARY='ANNUAL_FLOW_AND_PERIOD_END_BALANCE', ARQ='DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'))
        return dict(module=module, contexts=contexts, meta=meta)

    def _prepare_HISTORY2(self, module, family):
        # No Inputs.__init__/prepare, no old features/cohort values.
        loader = self.loader('_B39_D43_INPUT_DEFINITIONS', N/'D_REAL历史均秩研发恢复_v43/input_loader.py')
        loader.old.load_index_module()  # Exact class registration required by the trusted pickle.
        pin = next(p for p in family['inputs'] if p['path'].endswith('.pkl.gz'))
        state = pickle.loads(gzip.decompress(self.store.value(pin)))
        if state.get('origin') != 'REAL' or state.get('formula_values') != 0 or len(state['target']) != 2590:
            raise ValueError('TRUSTED_INPUT_CHECKPOINT_NOT_FORMULA_RESULTS')
        proof = dict(origin='REAL', input_kind='D22_1_ACCEPTED_PREPARED_ARY',
                     fields=['revenue','revenueusd','rnd'],
                     coverage_evidence=self.plan['history_coverage_evidence'])
        context = module.RealFinancialContext(state['index'], state['snapshots'], state['coverage'], proof)
        sessions = state['index'].sessions
        days = sessions.session_date.astype(str).tolist()
        closes = [str(v) for v in sessions.close_at.tolist()]
        def notice_clock(day):
            i = bisect.bisect_right(days, str(day))
            return closes[i] if i < len(days) else None
        return dict(module=module, context=context, notices=state['index'].notices.to_dict('records'),
                    notice_clock=notice_clock, input_checkpoint_pin=pin)

    def _prepare_BETA1(self, module, family):
        tail = {}
        clocks = {}
        histories = {}
        for pin, value in self.values(family):
            if pin['role'] == 'ACCEPTED_REFERENCE_MONTH_INPUT_NOT_FINAL_BETA_OUTPUT':
                month = pin['month']
                if value['month'] != month:
                    raise ValueError('OWN_REFERENCE_MONTH_ID')
                tail[month] = value
                clocks[month] = aware_beta_reference(value['reference_assumed_at'])
            elif pin['path'].endswith('.parquet'):
                bucket = int(Path(pin['path']).stem.rsplit('_', 1)[1])
                for ordinal, row0 in enumerate(value):
                    row = dict(row0, v16_bucket=bucket, v16_file_ordinal=ordinal)
                    histories.setdefault('SHARADAR:'+str(row['permaticker']), []).append(row)
        if len(tail) != 277:
            raise ValueError('FULL277_REFERENCE_MONTH_INPUTS')
        for rows in histories.values():
            rows.sort(key=lambda r: r['month'])  # No row removal or valid-only compression.
        return dict(module=module, tail_by_month=tail, month_clocks=clocks, target_histories=histories,
                    reference_proof=dict(origin='REAL', source_manifest=family['producer_manifest'],
                                         native_classes=16969, months=277, full_namespace_census=True,
                                         known_excluded_counts_retained=True, unknown_states_retained=True))

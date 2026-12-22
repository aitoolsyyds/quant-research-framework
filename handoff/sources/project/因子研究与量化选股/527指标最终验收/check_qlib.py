"""Compare the frozen Qlib route with the pinned official operators on small fixtures."""
import hashlib
import importlib.util
import json
from math import isclose, isfinite
from pathlib import Path
import re
import sys
from zipfile import ZipFile

import pandas as pd
from qlib.data import ops as installed_ops
from qlib.data.base import ExpressionOps
from qlib.data.cache import H

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parent
STAGE = FACTORS / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
SOURCE = FACTORS / '资料整理/全量因子指标目录_2026-12-01/composite/sources/qlib_ops.py'
ARCHIVE = FACTORS / '定义权威复核_2026-12-10/qlib_official_pinned.zip'
RUNTIME = STAGE / 'C_有限窗口135共享上下文_v39'
CATALOG = STAGE / 'D_REAL统一计算入口_v46/catalog.json'


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FixtureLeaf(ExpressionOps):
    def __init__(self, field, values):
        self.field = field
        self.values = pd.Series(values, dtype='float64')

    def __str__(self):
        return 'AuditLeaf_' + self.field

    def _load_internal(self, instrument, start_index, end_index, *args):
        return self.values.iloc[start_index:end_index + 1]

    def get_extended_window_size(self):
        return (0, 0)

    def get_longest_back_rolling(self):
        return 0


def endpoint(value):
    return float(value) if value is not None and isfinite(value) else None


def main():
    with ZipFile(ARCHIVE) as z:
        path, = (name for name in z.namelist() if name.endswith('/qlib/data/ops.py'))
        original = z.read(path)
    if SOURCE.read_bytes() != original:
        raise RuntimeError('Archived official operators differ from pinned repository')
    official = load_module('qlib.data.audit_pinned_ops', SOURCE)
    local = load_module('audit_project_component', RUNTIME / 'component.py')
    fixtures = load_module('audit_fixtures', RUNTIME / 'fixtures.py')
    records = json.loads(CATALOG.read_text())['records']
    baseline = json.loads((FACTORS / '定义权威复核_2026-12-10/qlib_exact_expression_check.json').read_text())
    upstream = {row['source_id']: row for row in baseline['rows']}
    ids = sorted(upstream)
    if len(ids) != 42 or set(ids) != {sid for sid in records if sid.startswith('QLIB::')}:
        raise RuntimeError('Qlib denominator mismatch')
    names = ('Ref', 'Slope', 'Mean', 'Corr', 'Log', 'IdxMax', 'IdxMin', 'Less', 'Greater', 'Max', 'Min', 'Quantile', 'Rank', 'Resi', 'Rsquare', 'Std', 'Sum', 'Abs')
    ops = {name: getattr(official, name) for name in names}
    cases = {}
    for profile in ('regular', 'ties_and_missing', 'nearly_constant', 'short_history'):
        fixture = fixtures.fixture(5 if profile != 'short_history' else 1)
        if profile == 'short_history':
            t = 2
            day = fixture['calendar'][t]
            fixture['schedules'] = [{'period_id':day['date'][:7].replace('-',''), 'index':t, 'signal_at':day['ready_at'], 'output_ids':fixture['ids']}]
        for row in fixture['rows']:
            t = row['index']
            fields = row['fields']
            if profile == 'ties_and_missing':
                for name in ('open', 'close', 'high', 'low', 'volume'):
                    if t % 9 == 4:
                        fields[name].update(value=None, state='SOURCE_NULL')
                    elif t % 9 == 6:
                        fields[name]['value'] = {'open':100., 'close':100., 'high':103., 'low':97., 'volume':0.}[name]
            elif profile == 'nearly_constant':
                for name, value in {'close':100. + (t % 7) * 2e-12, 'open':100., 'high':103., 'low':97., 'volume':1000. + (t % 5) * 1e-7}.items():
                    fields[name]['value'] = value
        ctx = local.Context(fixture)
        fields = {p: {f: [r['fields'][f]['value'] for r in fixture['rows'] if r['security_id'] == p] for f in ('open','high','low','close','volume')} for p in fixture['ids']}
        cases[profile] = (fixture, ctx, fields)
    results = []
    for sid in ids:
        rec = records[sid]
        route = local.ROUTES[sid]
        ref = upstream[sid]
        if not ref['exact_expression_equal'] or rec['parameters'] != route['parameters'] or rec['parameters']['formula'] != ref['official_expression']:
            raise RuntimeError(f'Definition mismatch {sid}')
        comparisons = []
        for profile, (fixture, ctx, fields) in cases.items():
            for q in fixture['schedules']:
                t = q['index']
                for security in fixture['ids']:
                    ctx.reset(security, q)
                    row, = local.evaluate(route, ctx)
                    variables = {name.upper(): FixtureLeaf(name, values[:t+1]) for name, values in fields[security].items()}
                    expression = re.sub(r'\$([a-z]+)', lambda m: m[1].upper(), ref['official_expression'])
                    # The expression comes from the checked fixed official generator output.
                    H['f'].clear()
                    try:
                        expr = eval(expression, {'__builtins__': {}}, ops | variables)
                        reference = endpoint(expr.load('AUTHORITY', 0, t).iloc[-1])
                    finally:
                        H['f'].clear()
                    actual = endpoint(row['raw'])
                    match = actual is reference if actual is None or reference is None else isclose(actual,reference,rel_tol=1e-8,abs_tol=1e-10)
                    comparisons.append({'profile': profile, 'security': security, 'endpoint': t, 'local': actual, 'authority': reference, 'match': match, 'local_status': row['status'], 'local_reasons': row['reason_codes']})
        results.append({'source_id':sid,'selected_column':ref['selected_column'],'expression':ref['official_expression'],'local_route':route['route_id'],'local_version':route['project_version'],'comparison':comparisons})
    diff = {row['source_id']: [x for x in row['comparison'] if not x['match']] for row in results if any(not x['match'] for x in row['comparison'])}
    receipt = {'scope':'Four bounded, synthetic diagnostic profiles. No historical scheduler or market dataset used. Numerical comparison is one part of final definition acceptance.', 'official_source_sha256':hashlib.sha256(original).hexdigest(), 'installed_ops_sha256': hashlib.sha256(Path(installed_ops.__file__).read_bytes()).hexdigest(), 'references':['https://github.com/microsoft/qlib/blob/54355232463878d2eebb91fe0ee5fa7fa1f5976c/qlib/contrib/data/loader.py','https://github.com/microsoft/qlib/blob/54355232463878d2eebb91fe0ee5fa7fa1f5976c/qlib/data/ops.py'], 'rows':results}
    (HERE/'Qlib42_实际路由与官方算子对照.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    print('definitions=',len(results), 'comparisons=',sum(len(row['comparison']) for row in results), 'ids_with_difference=', len(diff))
    for sid, mismatches in diff.items():
        print(sid, len(mismatches), mismatches[0])


if __name__ == '__main__':
    main()

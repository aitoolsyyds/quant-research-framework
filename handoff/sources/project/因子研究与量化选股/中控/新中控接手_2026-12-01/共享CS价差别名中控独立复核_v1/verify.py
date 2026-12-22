import sys
sys.dont_write_bytecode = True
from pathlib import Path
from decimal import Decimal, localcontext
import hashlib
import importlib.util
import json

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究')
BASE = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_市场66与月窗组件_v8'
A = BASE / 'BidAskSpread_shared_project_alias_v1'
OUT = Path(__file__).resolve().parent
def load(p): return json.loads(p.read_text())
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
manifest = load(A / 'delivery_manifest.json')
for item in manifest['files']:
    f = Path(item['path'])
    assert f.stat().st_size == item['bytes'] and sha(f) == item['sha256']
c = load(A / 'contract.json')
assert c['source_id'] == 'OSAP:2026.10:BidAskSpread'
assert c['version'] == 'PROJECT_SHARED_CS_HL_NO_QUOTE_STATUS_FILTER_BIDASKSPREAD_ALIAS_v1'
assert c['binding']['fields'] == ['stocks.high', 'stocks.low', 'stocks.date']
for pin in c['sources'] + list(c['parent_bindings'].values()) + [c['parent_acceptance']]:
    assert sha(Path(pin['path'])) == pin['sha256']
reader_path = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py'
sys.path.insert(0, str(reader_path.parent))
spec = importlib.util.spec_from_file_location('root_cs_alias_reader', reader_path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
reader = module.Stage5Reader()
assert reader.guard_identity() == c['stage5_identity']
decision = reader.read_for_use(c['source_id'], c['source_role'], purpose='stage6_numeric_validation', **c['stage5_identity'], binding=c['binding'], stage5_approval=c['stage5_approval'])
assert decision.allowed
# Consume accepted processed HL states only after the actual role check.
history = load(Path(c['parent_bindings']['CS_history_comparisons.json']['path']))
parent = load(Path(c['parent_bindings']['raw_results.json']['path']))
observed = {r['native_security_id']: r for r in load(A / 'raw_results.json')}
cases = []
daily_count = 0
with localcontext() as ctx:
    ctx.prec = 110
    divisor = Decimal(3) - Decimal(8).sqrt()
    for security in history:
        pid = security['native_security_id']
        values = []
        for row in security['daily']:
            if not row['date'].startswith('2020-12'):
                continue
            if row['beta'] is None or row['gamma'] is None:
                continue
            h, l, hp, lp, h2, l2 = [Decimal.from_float(float(row[k])) for k in ['high_t','low_t','high_lag','low_lag','high_2d','low_2d']]
            assert min(h,l,hp,lp,h2,l2) > 0
            beta = (h/l).ln() ** 2 + (hp/lp).ln() ** 2
            gamma = (h2/l2).ln() ** 2
            alpha = ((2*beta).sqrt() - beta.sqrt()) / divisor - (gamma/divisor).sqrt()
            exp_alpha = alpha.exp()
            spread = max(Decimal(0), 2*(exp_alpha-1)/(exp_alpha+1))
            assert abs(Decimal.from_float(row['spread']) - spread) <= Decimal('1e-12') + Decimal('1e-10')*abs(spread)
            values.append(spread)
            daily_count += 1
        # N1 counts non-NULL before truncation, including negative raw spreads.
        assert len(values) == 22
        mean = sum(values, Decimal(0)) / Decimal(len(values))
        target = observed[pid]
        prior = next(r for r in parent if r['source_id'] == 'JKP153:bidaskhl_21d' and r['native_security_id'] == pid)
        assert target['raw'] == prior['raw']
        assert target['N1_nonnull_source_expression'] == len(values)
        assert abs(Decimal.from_float(target['raw']) - mean) <= Decimal('1e-12') + Decimal('1e-10')*abs(mean)
        assert target['original_source_pipeline_equal'] is False
        assert target['score'] is None and target['future_label'] is None
        cases.append({'native_security_id':pid, 'N1':len(values), 'independent_SAS_expression_mean110':str(mean), 'observed':target['raw']})
assert len(cases) == 3 and daily_count == 66
result = {'status':'PASS_SHARED_CS_ALIAS_3CASES_66_DAILY_EXPRESSIONS','manifest_files_verified':len(manifest['files']),'cases':cases,'quote_cache_decodes':0,'original_source_body_reads':0,'A_math_imports':0,'accepted_parent_history_reads':1,'actual_stage5_guard_before_input_decode':True,'limits':['Explicit localCS project alias, not new independent alpha','No original CIZ quote-status/precomputedCSV/PERMNO pipeline equivalence','SAS expression mathematics checked; SAS runtime not executed','No efficacy or arbitrary historical output acceptance']}
(OUT / 'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(result['status'])

"""V3 observation only. Rank existing, time-bound values. Never dispatch a calculator."""
from datetime import datetime
from fractions import Fraction
from itertools import groupby
from pathlib import Path
import csv
import json
import math
import sys

from center import ROOT, M, check, guard, read, sha, external_output_lock, write

PLAN = ROOT / '因子历史库/规划与交接/2015-2025'
MANUAL = Path(__file__).with_name('V3.0执行手册.md')
TASKS = M / 'V3.0任务.json'
MOM, GP, ROC, NATR = 'JKP153:ret_12_1', 'JKP153:gp_at', 'TALIB::ROC', 'TALIB::NATR'
VARIANTS = {'long': ('momentum_12_1', 'gross_profit_assets', 'equal_weight'),
            'short': ('roc10_trend', 'roc10_reversal')}
TITLES = ('动量百分位', '毛利／总资产百分位', '两项百分位等权', 'ROC 追涨百分位', 'ROC 反转百分位')


def clock(value):
    t = datetime.fromisoformat(value)
    check(t.utcoffset() is not None, 'missing zone')
    return t


def percentiles(values):
    # Average rank divided by population size. Keep exact fractions until display.
    out = {}
    for _, group in groupby(sorted(values, key=values.get), key=values.get):
        ids = list(group)
        pct = Fraction(50 * (2 * len(out) + 1 + len(ids)), len(values))
        out.update(dict.fromkeys(ids, pct))
    return out


def observation(line, as_of, source_version, rows):
    """One row per expected ID, including missing values and explicit exclusions."""
    cut = clock(as_of)
    check(line in VARIANTS and isinstance(source_version, str) and source_version.strip(), 'source')
    factors = (MOM, GP) if line == 'long' else (ROC,)
    valid, excluded = {}, {}
    for r in rows:
        sid = r['security_id']
        check(type(sid) is str and sid.strip() and sid not in valid and sid not in excluded, 'duplicate or blank ID')
        reason = r.get('excluded')
        if not reason and (not isinstance(r['ticker'], str) or not r['ticker'].strip()):
            reason = '代码待核'
        if not reason and (not r.get('available_at') or clock(r['available_at']) > cut):
            reason = '输入晚到或无时间'
        if not reason and any(r.get(f) is None for f in factors):
            reason = '同池比较缺项'
        if reason:
            excluded[sid] = reason
            continue
        for f in factors + (NATR,):
            v = r.get(f)
            if v is not None:
                check(type(v) in (int, float) and math.isfinite(v) and (f != NATR or v >= 0), 'indicator')
        valid[sid] = r
    scores = [percentiles({i:r[f] for i,r in valid.items()}) for f in factors]
    if line == 'long':
        scores.append({i:(scores[0][i] + scores[1][i])/2 for i in valid})
    else:
        scores.append(percentiles({i:-r[ROC] for i,r in valid.items()}))
    result = {}
    for variant, score, title in zip(VARIANTS[line], scores, TITLES[:3] if line == 'long' else TITLES[3:], strict=True):
        full = []
        for rank, sid in enumerate(sorted(valid, key=lambda i:(-score[i], i)), 1):
            r = valid[sid]
            full.append(dict(security_id=sid, ticker=r['ticker'], rank=rank, score=float(score[sid]),
                             reason=title + ('，前20观察' if rank <= 20 else '，展示范围外'),
                             risk={'natr14':r.get(NATR)}))
        preview = dict(schema='research-watch-v3', line=line, as_of=as_of, variant=variant,
                       source_version=source_version, method_status='unverified',
                       coverage=dict(eligible=len(rows), scored=len(full)),
                       status='research_only' if full else 'insufficient', rows=full[:20])
        result[variant] = dict(preview=preview, full=full, excluded=excluded)
    return result


def read_rows(name):
    with (PLAN / name).open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def workflow():
    guard(PLAN)
    guard(M)
    check(sha(MANUAL) == sha(M / MANUAL.name) and sha(MANUAL) in Path('AGENTS.md').read_text(), 'manual drift')
    check(sha(PLAN/'执行手册.md') == sha(Path('tools/历史因子批次/执行手册.md')), 'batch manual')
    manifest = PLAN / '计划清单.json'
    check(sha(manifest) == '782e6a34ec6fc02f793fc1f1d8a20cd2def35d004ad671ae6bded531465ab01f', 'catalog')
    for name, expected in read(manifest)['files'].items():
        check(sha(PLAN/name) == expected, name)
    table = PLAN / 'MVP首批任务表.csv'
    check(sha(table) == '903330c8a8f26521d59bdd71855c871f31067731bf4ec4a1436eda8da434f0ab', 'MVP')
    catalog = read_rows('指标与组件.csv')
    ids = {r['source_id'] for r in catalog}
    primary = {MOM, GP, ROC, NATR}
    check(len(ids)==527 and len(catalog)==578 and primary <= ids, 'factor catalog')
    batches = read_rows(table.name)
    keys = {(r['month'],r['mvp_source_id']) for r in batches}
    check(len(batches)==528 and keys=={(f'{y}-{m:02}',i) for y in range(2015,2026)
                                       for m in range(1,13) for i in primary}, 'MVP coverage')
    tasks = {'input':[], 'watch':[], 'history':[]}
    for f in sorted(primary):
        tasks['input'].append({'factor':f,'role':'risk_only' if f==NATR else 'signal',
                               'review_batches':[r['batch_id'] for r in batches if r['mvp_source_id']==f]})
    for line, factors, periods in [('long',[MOM,GP],[1,3,6,12]),('short',[ROC],[1,5,10,20])]:
        task = dict(line=line, signals=factors, risk=NATR, variants=list(VARIANTS[line]))
        tasks['watch'].append(dict(task, display_limit=20, status='check_inputs'))
        tasks['history'].append(dict(task, windows=periods, unit='months' if line=='long' else 'sessions',
                                     extra_dependency='return_labels', status='check_inputs'))
    return dict(version='V3.0', manual=sha(MANUAL), producer=sha(Path(__file__)), catalog=sha(manifest),
                batch_manual=sha(PLAN/'执行手册.md'), primary_table=sha(table), tasks=tasks,
                on_demand=sorted(ids-primary), auto_expand=False, formal_execution=False)


def main():
    check(sys.argv[1:] in (['init'],['status']), 'use init or status')
    guard(M)
    with external_output_lock(M/'V3.0.lock'):
        plan = workflow()
        if sys.argv[1]=='init' and not TASKS.exists():
            write(TASKS, plan)
        check(read(TASKS)==plan, 'workflow drift')
        print(json.dumps(dict(version=plan['version'], review=sum(len(r['review_batches']) for r in plan['tasks']['input']),
                              deferred=len(plan['on_demand']), auto_expand=False, formal_execution=False,
                              sha256=sha(TASKS))))


if __name__ == '__main__':
    main()

"""07T only. Replay a source revision and append using frozen IDs and eligibility."""
import csv
import argparse
import sqlite3
from contextlib import closing
import gzip
import hashlib
import json
import math
from collections import Counter
from fractions import Fraction as F
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from center import M, guard, check, sha, write, read, external_output_lock
from normalize import connect
from trial_v32 import DB, TARGET, bind, task_check, csvfile, record, data, evaluate, rank, display
from trial_risk_v32 import CAL, SEED, frame, sources, eligibility, series, calc
from verify_trial_v32 import rows

RISK = TARGET / '波动风险-e96c5570b941'
SCRIPT = Path(__file__).resolve()
FIELDS = ('收盘', '成交量', '最低', '最高')


def fingerprint(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, allow_nan=False).encode()).hexdigest()


def prices(row):
    if row is None:
        return None
    return tuple(F(row[i]) if row[i] else None for i in (0, 1, 3, 4))


def changes(old, new):
    if old is None or new is None:
        return [] if old == new else ['新增' if old is None else '缺失']
    return [k for k, a, b in zip(FIELDS, prices(old), prices(new)) if a != b]


def advance(atr, prior, row, day, limit):
    c, v, lo, hi = map(float, prices(row))
    check(day <= row[2] <= limit and all(map(math.isfinite, (c, v, lo, hi)))
          and 0 < lo <= c <= hi and v >= 0, 'invalid bar ' + day)
    return (13 * atr + max(hi, prior) - min(lo, prior)) / 14, c


def update_risk(days, current, cached, limit):
    # Only a verified, contiguous prefix is reusable. A changed close affects the next range.
    check(days == sorted(set(days)) and days and days[0] > cached['through'], 'calendar')
    state = cached['base']
    prefix = 0
    dirty = False
    for i, d in enumerate(days):
        row = current[d]
        prior = cached['bars'].get(d)
        dirty |= prior is None or bool(set(changes(prior, row)) - {'成交量'})
        if dirty:
            state = advance(*state, row, d, limit)
        else:
            check(d <= row[2] <= limit and F(row[1]) >= 0, 'stamp or volume')
            state = cached['states'][d]
            prefix = i + 1
    return 100 * state[0] / state[1], prefix


def seed(db, doc, files, pool, accepted, pins):
    bind(CAL, 'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14', pins)
    with gzip.open(CAL, 'rt') as f:
        sessions = [r['session_date'] for r in csv.DictReader(f) if SEED <= r['session_date'] <= doc['signal']]
    old, recent, prior = sources(db, 'short', doc, files, pins, sessions)
    blocked, splits = eligibility(db, 'short', doc, files, pool, prior, pins, old, recent)
    overlap = doc['days'][:9]
    check(overlap[-1] == '2026-12-11' and sessions[-12] == '2026-11-30', 'snapshot seam')
    baseline = {t: {} for t in pool if prior[t] == [pool[t]['security_id']]}
    for t,d,c,v,u,lo,hi in db.execute("""select ticker,date,close,volume,lastupdated,low,high
        from read_parquet(?) where date between ? and ?""",
        [[p for p in old if '/year=2026/' in p], overlap[0], overlap[-1]]).fetchall():
        if t in baseline:
            check(d in overlap and d not in baseline[t] and d <= u <= '2026-12-12', 'old bar')
            baseline[t][d] = (c,v,u,lo,hi,c)
    state = {}
    for t, it in groupby(series(db, old, recent, accepted), lambda x: x[0]):
        check(t not in state and not blocked[t] and t in accepted, 'risk identity')
        history = [bar for bar in it if bar[1] < overlap[0]]
        status, _, _, atr, _ = calc(history, sessions[:-11], '2026-12-16', splits[t])
        check(status == '快照复算' and sorted(baseline[t]) == overlap, 'invalid seed')
        base = atr, history[-1][4]
        checkpoints = {}
        cursor = base
        for d in overlap:
            cursor = advance(*cursor, baseline[t][d], d, '2026-12-12')
            checkpoints[d] = cursor
        state[t] = dict(through=sessions[-12], base=base, bars=baseline[t], states=checkpoints)
    check(state.keys() == accepted, 'checkpoint denominator')
    return dict(overlap=overlap, baseline=baseline, risk=state)


def compare_risk(cached, current, days, ref, limit):
    report = [['永久ID','代码','风险状态','复用天数','重算天数','起算日','未修订对照NATR%','更新NATR%','变化百分点']]
    counts = Counter()
    errors = []
    for t, row in sorted(ref.items()):
        sid = row['永久ID']
        if not row['快照NATR14%']:
            counts['unknown'] += 1
            report.append([sid,t,row['状态或缺口']] + ['']*6)
            continue
        checkpoint = cached['risk'][t]
        pct, n = update_risk(days, current[t], checkpoint, limit)
        # Counterfactual, same two appended sessions, retaining the earlier bars.
        alternative, _ = update_risk(days, {**current[t], **checkpoint['bars']}, checkpoint, limit)
        errors.append(abs(pct - float(row['快照NATR14%'])))
        check(errors[-1] < 1e-8, 'risk mismatch ' + t)
        counts['checked'] += 1
        counts['reused_bars'] += n
        counts['calculated_bars'] += len(days)-n
        counts['revised_paths'] += n < len(cached['overlap'])
        counts['changed_natr'] += abs(pct-alternative) > 1e-8
        report.append([sid,t,row['状态或缺口'],n,len(days)-n,days[n] if n<len(days) else '',
                       round(alternative,9),round(pct,9),round(pct-alternative,9)])
    return report, dict(counts, max_error=max(errors))


def compare_scores(doc, pool, current, baseline, meta, actions, reports, folder, overlap):
    days = doc['days']
    old_quotes = {}
    comparable = {}
    changed = {}
    delta = [['永久ID','代码','日期','字段','旧收盘','新收盘','旧成交量','新成交量','旧最低','新最低','旧最高','新最高','旧更新日','新更新日']]
    metrics = Counter()
    work = [['永久ID','代码','ROC处理','行情变更交易日数','首个高低收变更日','仅更新日变更数']]
    for t,r in sorted(pool.items()):
        sid = r['security_id']
        if t not in baseline:
            work.append([sid,t,'旧版身份未匹配，仅按新版本重算','','',''])
            metrics['identity_held'] += 1
            changed[t] = r
            continue
        comparable[t] = r
        old_quotes[t] = {d:v for d,v in current[t].items() if d not in overlap} | baseline[t]
        updates = 0
        first = ''
        stamps = 0
        for d in overlap:
            a,b = baseline[t].get(d),current[t].get(d)
            fields = changes(a,b)
            if fields:
                updates += 1
                if set(fields)-{'成交量'} and not first:
                    first = d
                metrics.update(fields)
                metrics['changed_keys'] += 1
                delta.append([r['security_id'],t,d,'、'.join(fields)] +
                    [x[i] if x else '' for i in (0,1,3,4,2) for x in (a,b)])
            if not a or not b:
                metrics['incomplete_pairs'] += 1
            elif a[2] != b[2] and not fields:
                metrics['stamp_only'] += 1
                stamps += 1
            if b:
                check(d <= b[2] <= meta['clock'][:10], 'new timestamp')
            if fields and d in (days[0],days[-1]):
                changed[t] = r
        work.append([sid,t,'端点变更重算' if t in changed else '复用固定端点结果',updates,first,stamps])
    old = evaluate('short', meta, comparable, old_quotes, actions, reports)
    # Refresh the evidence vector even when an interior change has no effect on ROC.
    inc = {s:dict(x, prices=[current[x['t']].get(d,[None])[0] for d in days]) for s,x in old.items()}
    inc.update(evaluate('short', meta, changed, current, actions, reports))
    full = evaluate('short', meta, pool, current, actions, reports)
    check(full == inc and len(full)==doc['pool'], 'delta vs full')
    boards = {}
    for index,key in [(3,'roc10_trend'),(4,'roc10_reversal')]:
        ordered,score,_ = rank(inc,index)
        before = rank(old,index)[0]
        board = rows(folder/(key+'.csv'))
        check(len(board)==len(inc) and [r['永久ID'] for r in board]==ordered+sorted(inc.keys()-score.keys()),'order')
        for j,r in enumerate(board,1):
            s = r['永久ID']
            check(r['代码']==inc[s]['t'] and r['名次']==(str(j) if s in score else '') and
                  r['百分位得分']==(str(display(score[s])) if s in score else ''), 'board value')
        boards[key]=dict(scored=len(score),missing=len(inc)-len(score),top20_delta=len(set(ordered[:20])-set(before[:20])),
                         full_order_matches=True,reference_score_matches=True)
    return work,delta,dict(metrics, matched_ids=len(comparable), recalculated=len(changed),
                      reused=len(pool)-len(changed), boards=boards)



def restore(code, pins):
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as conn:
        entries = conn.execute("select receipt,digest from evidence where step='03'").fetchall()
    candidates = []
    for path,h in entries:
        p = Path(path)
        if p.name!='更新核对.json' or p.parent.parent!=TARGET or not p.parent.name.startswith('短线增量回放-'):
            continue
        check(sha(p)==h, 'prior receipt')
        info = read(p)
        if info['code']==code and pins.items() <= info['inputs'].items():
            candidates.append((p,info))
    check(len(candidates)==1, 'missing or ambiguous checkpoint')
    p,info = candidates[0]
    state = p.parent/'风险检查点.json'
    check(sha(state)==info['files'][state.name], 'checkpoint drift')
    pins.update(info['inputs'])
    return read(state)


def run(resume=False):
    task_check()
    pins = {}
    folder, doc, files, pool = frame('short', pins)
    for name,h in [('风险核对.json','6fc2bf4b09ef7a49cc96e346f8a30566fb7806ab9af2cb91f54852029fef1313'),
                   ('独立复核-872573b61ebc.json','f37e50eb88ddb4d73fadbe413d1a6177b9bf4f4f5dc9bc38175b4b4b4f925cb2')]:
        bind(RISK/name,h,pins)
    bind(RISK/'short.csv',read(RISK/'风险核对.json')['files']['short.csv'],pins)
    ref = {r['代码']:r for r in rows(RISK/'short.csv')}
    check(ref.keys()==pool.keys() and all(r['永久ID']==pool[t]['security_id'] for t,r in ref.items()),'identity')
    accepted = {t for t,r in ref.items() if r['快照NATR14%']}
    code = {n:sha(SCRIPT.with_name(n)) for n in (SCRIPT.name,'trial_v32.py','trial_risk_v32.py',
            'research_v3.py','verify_trial_v32.py','center.py','normalize.py','watch_actions_dec16.py',
            'check_watch_inputs_dec16.py','research_gp_clock.py')}
    with connect() as db:
        meta,_,current_pool,quotes,actions,reports = data('short', db, pins)
        check(pool==current_pool and meta['signal_days']==doc['days'], 'frozen snapshot')
        if resume:
            base = restore(code,pins)
        else:
            base = seed(db,doc,files,pool,accepted,pins)
    check(all(sha(Path(p))==h for p,h in pins.items()), 'input changed')
    digest = fingerprint(dict(pins=pins,code=code))
    dst = TARGET/('短线增量回放-'+digest[:16])
    guard(dst)
    with TemporaryDirectory(dir=TARGET) as scratch:
        work = Path(scratch)/'result'
        work.mkdir()
        state = work/'风险检查点.json'
        write(state,base)
        previous = dst/state.name
        if dst.exists():
            check(sha(previous)==sha(state),'checkpoint drift')
        saved = read(previous if dst.exists() else state)
        check(fingerprint(saved)==fingerprint(base),'state readback')
        changes_by_id,delta,score_stats = compare_scores(doc,pool,quotes,saved['baseline'],meta,actions,reports,folder,saved['overlap'])
        risk,risk_stats = compare_risk(saved,quotes,doc['days'],ref,doc['cutoff'][:10])
        csvfile(work/'逐股处理.csv',changes_by_id)
        csvfile(work/'行情差异.csv',delta)
        csvfile(work/'逐股风险更新.csv',risk)
        check(len(rows(work/'逐股处理.csv'))==len(pool) and len(rows(work/'行情差异.csv'))==score_stats['changed_keys'] and
              len(rows(work/'逐股风险更新.csv'))==len(pool),'readback')
        report = dict(grade='C',formal=False,signal=doc['signal'],cutoff=doc['cutoff'],received=doc['received'],
            old_received=read(next(Path(p) for p in pins if '/stocks/20261213-r1/manifest.json' in p))['fetched'],
            overlap=saved['overlap'],append=doc['days'][9:],pool=len(pool),roc=score_stats,natr=risk_stats,
            scope='固定12月15日试排池、身份、公司行动、风险资格及两日新增行情，仅切换前九日同源行情。无旧身份匹配的保留当前结果并单列。更新日单独统计。未修订对照为敏感性测试。未独立核实资格及行情，未接入下一日、收益或正式观察。',
            code=code,inputs=pins,files={p.name:sha(p) for p in sorted(work.iterdir())})
        write(work/'更新核对.json',report)
        check(all(sha(SCRIPT.with_name(k))==v for k,v in code.items()),'code changed')
        guard(dst)
        if not dst.exists():
            work.rename(dst)
        proof=dst/'更新核对.json'
        check(read(proof)==report and all(sha(dst/k)==v for k,v in report['files'].items()), 'receipt drift')
        record('03',proof)
        print(dst,sha(proof),score_stats,risk_stats)


if __name__=='__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--resume',action='store_true',help='Use one verified risk checkpoint and skip seed history')
    args = parser.parse_args()
    with external_output_lock(M/'V3.2.lock'):
        run(args.resume)


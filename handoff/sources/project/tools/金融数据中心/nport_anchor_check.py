"""Reconstruct class, cutoff and identifier decisions independently from verified N-PORT rows."""
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path
from zipfile import ZipFile
import csv, io, re, sys

from center import M, guard, check, read, sha, external_output_lock
from evidence import save_new, acquisition
from governance import WORK, SNAP
from normalize import connect
from nport_anchors import OUT as AN, NP, FINAL, BATCH, config

SCRIPT = Path(__file__)
OUT = WORK/'基金持仓同类标识独立回读'/sha(SCRIPT)[:16]/AN.parent.name

def tickers():
    source = read(SNAP)['tickers']
    path = Path(source['path'])
    digest = sha(path)
    check(digest == acquisition()['tables']['tickers']['sha256'], 'D002 主档')
    master = defaultdict(set)
    with ZipFile(path) as z, z.open(z.namelist()[0]) as f:
        for r in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True):
            if r['table'] != 'holdings_investor':
                for c in r['cusips'].split():
                    master[c].add(r['ticker'])
    return master,digest

@lru_cache(maxsize=200000)
def good(code):
    if not re.fullmatch('[0-9A-Z]{8}[0-9]',code) or code == '000000000':
        return False
    digits = ''.join(str(int(v,36)*w) for v,w in zip(code,(1,2,1,2,1,2,1,2,1)))
    return sum(map(int,digits)) % 10 == 0

def state(f,first,day,count,t,c,kind):
    sub,cik,sid,filed,date = f
    if filed >= day: return 'LATE_OR_SAME_DAY'
    if not first <= date <= filed: return 'PERIOD'
    if sub != 'NPORT-P' or count != 1: return 'VERSION'
    if not re.fullmatch('[0-9]{10}',cik or '') or not re.fullmatch('S[0-9]{9}',sid or ''): return 'REPORTER'
    if not good(c) or not re.fullmatch('[A-Z][A-Z0-9.-]{0,12}',t) or t in ('NONE','NULL'): return 'IDENTIFIER'
    return 'CO_REPORTED' if kind else 'CLASS'

def observations(db,key,cfg,stats):
    day = cfg['day']
    filings = {}
    group = Counter()
    for a,sub,cik,sid,filed,date,_ in db.read_parquet(str(NP/key/'申报.parquet')).fetchall():
        check(a not in filings,'申报重复')
        filings[a] = (sub,cik,sid,filed,date)
        if filed < day:
            group[cik,sid,date] += 1
    by_id,weak = {},defaultdict(set)
    kinds = {('EC','CORP'):'SHR',('EC','RF'):'FND',('STIV','RF'):'FND',('EP','CORP'):'PRF'}
    states = Counter()
    q = db.execute("""select s.accession_number,ticker,cusip,asset_cat,issuer_type,unit,derivative_cat,
        o.state,o.securitytype from read_parquet(?) s full join read_parquet(?) o
        using(accession_number,holding_id,identifiers_id)""",
        [str(NP/key/'标识.parquet'),str(AN/key/'observed.parquet')])
    while block := q.fetchmany(32768):
        for a,t,c,asset,issuer,unit,deriv,actual,cls in block:
            f = filings[a]
            _,cik,sid,filed,date = f
            if filed < day and good(c):
                weak[t].add(c)
            kind = kinds.get((asset,issuer)) if unit=='NS' and deriv=='' else None
            expected = state(f,cfg['first'],day,group[cik,sid,date],t,c,kind)
            check((expected,kind)==(actual,cls),'标识与报告日')
            states[expected] += 1
            if expected != 'CO_REPORTED': continue
            r = by_id.setdefault((t,kind,c),[0,set(),set(),date,date,filed])
            r[0] += 1
            r[1].add(cik)
            r[2].add((cik,sid))
            r[3:] = min(date,r[3]),max(date,r[4]),max(filed,r[5])
    check(dict(states)==stats['statuses'],'观察数')
    return by_id, weak, states

def review(db,key,cfg,stats,master):
    raw,weak,states = observations(db,key,cfg,stats)
    choices = defaultdict(dict)
    symbols = Counter(c for _,_,c in raw)
    for (t,k,c),(n,regs,series,lo,hi,end) in raw.items():
        names = master.get(c,set())
        label = ('NO_MASTER' if not names else 'MASTER_AMBIGUOUS' if len(names)>1
                 else 'MASTER_SAME' if t in names else 'MASTER_OTHER')
        choices[t,k][c] = n,len(regs),len(series),lo,hi,end,label
    for t,k,c,n,nr,ns,lo,hi,end,ids,syms,label in db.read_parquet(str(AN/key/'pairs.parquet')).fetchall():
        raw.pop((t,k,c))
        check(choices[t,k][c]==(n,nr,ns,lo,hi,end,label) and (ids,syms)==(len(choices[t,k]),symbols[c]),'双向映射')
    check(not raw,'遗漏标识')
    def at(path,cols):
        data = db.execute('select ticker, securitytype,'+cols+' from read_parquet(?) where date=?',
                          [str(path),cfg['day']]).fetchall()
        items = {(t,k):v for t,k,*v in data}
        check(len(data)==len(items),'季度键重复')
        return items
    positions = at(BATCH/'current_rows.parquet','n,orphan,basis')
    risks = at(FINAL/'prior_only.parquet','risk')
    counts = Counter()
    results = db.read_parquet(str(AN/key/'review.parquet')).fetchall()
    for date,t,k,n,orphan,basis,risk,weak_count,ids,c,syms,label,nr,ns,hint in results:
        check(date==cfg['day'] and positions.pop((t,k))==[n,orphan,basis] and risks.pop((t,k))==[risk],'季度主键')
        opts = choices[t,k]
        check((len(weak[t]),len(opts))==(weak_count,ids),'候选数量')
        if len(opts)!=1:
            check((c,syms,label,nr,ns)==(None,)*5,'多解不取')
            reason = 'MANY_IDS' if opts else 'UNAVAILABLE'
        else:
            _,regs,series,_,_,_,m = opts[c]
            check((syms,label,nr,ns)==(symbols[c],m,regs,series),'标识依据')
            if syms>1: reason='REUSED_ID'
            elif m in ('MASTER_AMBIGUOUS','MASTER_OTHER'): reason='MASTER_RISK'
            elif k=='FND' and risk!='SINGLE_CLUE': reason='REGISTRATION_RISK'
            else: reason='ONE_REGISTRANT' if regs==1 else 'MULTIPLE_REGISTRANTS'
        check(reason==hint,'季度判断')
        counts[reason] += n
    check(not positions and not risks and len(results)==stats['rows'][0] and sum(counts.values())==stats['rows'][3],'季度覆盖')
    return dict(observations=sum(states.values()),accepted_as_clue=states['CO_REPORTED'],
                codes=len(results),positions=sum(counts.values()),by_reason=dict(counts))

def run(keys):
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    master,digest = tickers()
    check(good('037833100') and not any(map(good,['037833101','000000000','','123??'])),'校验位反例')
    for key in keys:
        cfg = config(key)
        src = AN/key/'覆盖.json'
        report = read(src)
        check(read(AN/(key+'.json'))==cfg and sha(AN/(key+'.json'))==report['binding']
              and all(sha(src.parent/n)==h for n,h in report['files'].items()),'来源')
        with connect() as db:
            result = review(db,key,cfg,report['stats'],master)
        dest = OUT/(key+'.json')
        evidence = dict(program=sha(SCRIPT),master=digest,reference=sha(src),config=cfg,counts=result,eligible=False)
        digest_out = save_new(dest,evidence)
        check(read(dest)==evidence,'回读')
        print(key,digest_out,result,flush=True)

if __name__=='__main__':
    with external_output_lock(M/'基金持仓标识独立回读.lock'):
        run(sys.argv[1:])

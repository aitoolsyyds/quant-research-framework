"""Verify public reporting by date. No request includes a symbol or position."""
import csv,time
from collections import defaultdict,Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from event_history import ROOT, URL, tape, public
from pressure_v40 import A
from returns_v40 import M,guard,external_output_lock,check,sha,read,now,write
from verify_returns_v40 import X
CODE=Path(__file__).resolve()
OUT=X/('大涨成交报送-'+sha(CODE)[:12])

def selected():
    check(sha(A/'核对.json')=='16a5c2e24a841522a75e1fb30b3014ef354d4c9ec81028c4283dcdc148a884fc','audit')
    f=A/'大涨88.csv'
    check(sha(f)==read(A/'核对.json')['files'][f.name],'rows')
    with f.open() as fp:items=[r for r in csv.DictReader(fp) if r['cmp1']==r['cmp2']=='4']
    check(len(items)==len({(r['sid'],r['d']) for r in items})==65 and all(
      '2015-01-01'<=r['d']<r['en']<r['ex']<='2020-12-31' and r['method']=='down_r' for r in items),'scope')
    return items

def verify(items,limit):
    days=defaultdict(set)
    for r in items:
        for k in ['en','ex']:days[r[k]].add(r['ticker'])
    check(len(days)==117,'dates')
    pins={str(A/'核对.json'):sha(A/'核对.json'),str(A/'大涨88.csv'):sha(A/'大涨88.csv')}
    seen={}
    budget=[limit]
    for i,(day,syms) in enumerate(sorted(days.items())):
        feed='FNSQ' if day<'2018-08-01' else 'CNMS'
        name=feed+'shvol'+day.replace('-','')+'.txt'
        f=ROOT/name
        errors=sorted(ROOT.glob(f.stem+'-failed-*.json'))
        for err in errors:pins[str(err)]=sha(err)
        if not f.exists() and errors:
            # Only the reviewed connection reset, with no HTTP refusal or retry-after.
            check([p.name for p in errors]==['FNSQshvol20160317-failed-1797431255446147000.json']
              and read(errors[0])==dict(at='2026-12-16T14:27:35.446162+00:00',name=name,status=None,error='URLError',wait=None)
              and not f.with_suffix('.json').exists() and not f.with_suffix('.part').exists() and budget[0]>0,'review failure')
            time.sleep(3)
            public(name,URL+name)
            budget[0]-=1
        result=tape(day,feed,budget)
        check(result is not None,'incomplete')
        src,data=result
        pins[str(f)]=src['source']['sha256']
        pins[str(f.with_suffix('.json'))]=src['meta']
        lines=f.read_text(encoding='ascii').splitlines()
        check(len(lines)==src['lines']+2 and lines[-1]==str(len(lines)-2),'length')
        refs={row[1]:(j,row[4]) for j,raw in enumerate(lines[1:-1],2)
              if (row:=raw.split('|'))[1] in syms}
        for t in syms:
            match=data.get(t)
            evidence=(match['line'],match['raw'][4]) if match else None
            check(refs.get(t)==evidence,'row and volume')
            seen[t,day]=(name,*(evidence or (None,None)),bool(match and match['positive']))
        if i%20==0:print('days',i+1,'new',limit-budget[0],flush=True)
    return pins,seen


def reconcile(td,items,seen):
    result=[]
    for r in items:
        t=r['ticker']
        v={k:r[k] for k in ['sid','ticker','d','lock_day','en','ex','price_r','scored_n',
                'last_dt','bars','positive_days','adv20','one_pct_adv','jump_diff']}
        for k in ['en','ex']:
            name,line,total,positive=seen[t,r[k]]
            v.update({k+'_file':name,k+'_row':line,k+'_volume':total,k+'_same_symbol':positive})
        v['both']=v['en_same_symbol'] and v['ex_same_symbol']
        v['prior_daily_capacity']='unknown' if not r['one_pct_adv'] else ('below' if float(r['one_pct_adv'])<5000 else 'at_least')
        check(r['last_dt']<=r['lock_day']<r['en'] and abs(float(r['jump_diff'])-
             (1/20-1/int(r['scored_n']))*float(r['price_r'])/1508)<1e-12,'weights')
        result.append(v)
    with (td/'逐股成交线索.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,list(result[0]))
        w.writeheader()
        w.writerows(result)
    return [dict(group=k,n=len(v),contribution_pp=sum(float(r['jump_diff']) for r in v)*100)
       for k,v in [('total',result),('both',[r for r in result if r['both']]),
                   ('other',[r for r in result if not r['both']])]+
         [(j,[r for r in result if r['prior_daily_capacity']==j]) for j in ('unknown','below','at_least')]]

if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch',type=int,default=0)
    n=parser.parse_args().fetch
    check(0<=n<=117,'budget')
    guard(ROOT,1<<30)
    guard(OUT,1<<30)
    with external_output_lock(M/'V4.0.lock'):
        items=selected()
        pins,seen=verify(items,n)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as work:
                td=Path(work)
                groups=reconcile(td,items,seen)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,grade='C',formal=False,groups=groups,days=117,
                  note='按日期检查 FNSQ 或 CNMS 同代码报送，未见不能推断未成交。非开盘价格、历史身份证明或全市场成交量。以入场前20日均成交额代理值的1%对比5000美元假设席位，不作为可成交判断。',
                  files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(doc['pins']==pins and all(sha(OUT/k)==v for k,v in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['groups'])


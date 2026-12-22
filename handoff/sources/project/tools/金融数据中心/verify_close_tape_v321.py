"""Independent source-line verification of the R3 volume annotation and HTML navigation."""
from close_tape_v321b import OUT,REPORT,BOARD,CODE as SOURCE,PAGE,REASON,KEYS
from pathlib import Path
from collections import Counter
from center import guard,M,check,sha,read,write,external_output_lock
from trial_v32 import task_check,record
from third_trial_v321 import CAPTURE,SNAP3
from verify_trial_v32 import rows
from verify_volume_venue_v321 import read_day
from event_tape import ROOT
from show_trial_v32 import TestLinks
from decimal import Decimal
from tempfile import TemporaryDirectory
import csv

CODE=Path(__file__).resolve()
PROOF=OUT/('独立核验-'+sha(CODE)[:12]+'.json')

def run():
    task_check()
    check(sha(REPORT)=='77093e49cad72f0a48b5b567a82690428fc6d730f8e63aa247a11b5201621920','receipt')
    doc=read(REPORT)
    check(doc['code']==sha(SOURCE) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'pins')
    check(all(sha(OUT/n)==h for n,h in doc['files'].items()),'files')
    allrows=rows(OUT/'全池逐日.csv')
    joined={(r['日期'],r['代码']):r for r in allrows}
    pool={r['symbol']:r['security_id'] for r in read(SNAP3)['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    check(len(joined)==len(allrows)==28996 and len(set(pool.values()))==2636,'universe')
    gaps={r['代码']:r for r in rows(OUT/'缺口逐股.csv')}
    seen=set()
    inputs=read(CAPTURE)['pages']
    dates=sorted(d for d in inputs if d.startswith('2026-'))
    evidence={}
    for d in dates:
        p=ROOT/('CNMSshvol'+d.replace('-','')+'.txt')
        meta,hits=read_day(p,pool)
        with Path(inputs[d]['path']).open(encoding='utf-8-sig') as stream:
            raw={r['ticker']:(n,r) for n,r in enumerate(csv.DictReader(stream),2)}
        check(len(raw)==inputs[d]['rows'],'raw')
        for t,sid in pool.items():
            r=joined[d,t]
            check(r['永久ID']==sid and r['FINRA收件UTC']==meta[2],'identity')
            n,q=raw.get(t,('',{}))
            check([r[k] for k in ('行情行号','收盘','供应商量')]==[str(n),q.get('close',''),q.get('volume','')],'price')
            ln,v,venue=hits.get(t,('','',''))
            check([r[k] for k in ('FINRA行号','FINRA报送量','报送设施')]==[str(ln),v,venue],'filing')
            check(not v or Decimal(v)>0,'positive')
            check(r['同日核查']==('同码有正量报送' if v else '未检出'),'report')
            check(r['行情状态']==('缺行情' if not q else '正量' if Decimal(q['volume']) else '记零'),'state')
            if d in (dates[0],dates[-1]):evidence[d,t]=(q.get('volume'),v)
    hold_counts=Counter()
    for t in pool:
        a,b=evidence[dates[0],t]
        c,d=evidence[dates[-1],t]
        z=(a is not None and Decimal(a)==0)
        if not z and c is not None:continue
        seen.add(t)
        row=gaps[t]
        check([row[k] for k in ('起点量','起点报送量','末日报送量')]==[a,b,d],'gap row')
        check(row['按报价缺口分组']==('仅起点记零' if c else '两端' if z else '仅末日'),'group')
        why=[]
        if z:why.append('供应商成交量记零 2026-12-01（FINRA '+('同码有正量报送' if b else '未检出')+'）')
        if not c:why.append('供应商缺行情 2026-12-15（FINRA '+('同码有正量报送' if d else '未检出')+'）')
        check('，'.join(why)==row['逐股依据'],'label')
        hold_counts[row['按报价缺口分组']]+=1
    check(seen==gaps.keys() and len(seen)==89,'all gaps')
    fail=BOARD/'报送对照-25ca60d825b4'
    check(sha(fail/REPORT.name)==doc['supersedes'],'failure trace')
    counts=[]
    for k in KEYS:
        old,new=[rows(folder/(k+'.csv')) for folder in (BOARD,OUT)]
        prior=rows(fail/(k+'.csv'))
        check(len(prior)==2636 and sum(x['ROC10%']!=z['ROC10%'] for x,z in zip(old,prior))==1846,'text regression')
        check(len(old)==len(new)==2636,'full boards')
        for x,y in zip(old,new):
            if x['代码'] in gaps:
                check(not x['名次'] and not x['百分位得分'],'held')
                x[REASON]=gaps[x['代码']]['逐股依据']
            check(x==y and '无成交' not in y[REASON],'stability')
        counts.append(sum(bool(x['名次']) for x in new))
    check(counts==[2492,2492],'scores')
    page=PAGE.read_text()
    l=TestLinks()
    l.feed(page)
    check(len(l.links)==17 and all((link[1:] in l.ids if link.startswith('#') else (OUT/link).is_file()) for link in l.links),'links')
    check(all(k+'.csv' in l.links for k in KEYS) and '无成交' not in page,'new links')
    return dict(code=sha(CODE),receipt=sha(REPORT),score=counts,days=len(dates),rows=len(allrows),reasons=dict(hold_counts),
                links=len(l.links),grade='C',formal=False,returns_read=False)
if __name__=='__main__':
    guard(PROOF)
    with external_output_lock(M/'V3.2.lock'):
        result=run()
        if not PROOF.exists():write(PROOF,result)
        check(read(PROOF)==result,'receipt')
        record('03',PROOF)
        print(PROOF,sha(PROOF),result)

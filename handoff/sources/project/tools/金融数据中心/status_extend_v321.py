"""Check full daily index dates following SEC bulk release for the short-line pool. No trading conclusions."""
import json,time,argparse
from collections import Counter,defaultdict
from status_filings_v321 import PLAN,OUT,REG,seats,rows,RAW,verify_doc,fetch
from center import M,sha,check,guard,read,now,external_output_lock
from trial_v32 import bind
from daily_indexes import path,receipt,check_file,download
from receipt_security_v31 import BASE,capture
from evidence import save_new
from pathlib import Path
CODE=Path(__file__).resolve()
SUB=OUT/('短线补日-'+sha(CODE)[:12])
REPORT=SUB/'补日.json'
RAW0=BASE/('20261216-短线补日-'+sha(CODE)[:12])
def main(online):
    guard(SUB,4<<30)
    SUB.mkdir(exist_ok=True)
    pins,flagged=seats()
    bind(PLAN,'983f411954f08dd221904ca722487b5ff0d96d32056e24c6b4766654cb548925',pins)
    check(read(PLAN)['seats']==flagged,'map')
    watched={x['cik']:k for k,x in flagged.items() if x['d']=='2026-12-15'}
    roster=rows(REG.parent/'全池登记线索.csv')
    pool=defaultdict(list)
    for r in roster:
        if r['信号日']=='2026-12-15':pool[r['CIK']].append([r['永久ID'],r['代码']])
    check(len(watched)==12 and sum(map(len,pool.values()))==2636,'pool')
    cat='2026/QTR4/index.json'
    pins[str(receipt(cat))]=check_file(cat)
    pins[str(path(cat))]=sha(path(cat))
    links={r['name']:r['href'] for r in read(path(cat))['directory']['item']}
    result=[]
    for d in ('20261214','20261215'):
        n='master.'+d+'.idx'
        check(links[n]==n,'catalog')
        k='2026/QTR4/'+n
        if not path(k).exists() and online:download(k)
        pins[str(receipt(k))]=check_file(k)
        pins[str(path(k))]=sha(path(k))
        text=path(k).read_bytes().decode('latin1')
        check('Daily Index of EDGAR Dissemination Feed' in text and 'Dec '+d[-2:]+', 2026' in text[:500] and
              'CIK|Company Name|Form Type|Date Filed|File Name' in text,'daily index')
        count=0
        for pos,line in enumerate(text.split('\n'),1):
            if not line[:1].isdigit():continue
            c,company,form,fd,link=line.strip().split('|')
            count+=1
            cik=c.zfill(10)
            if cik not in pool:continue
            result.append(dict(index=d,pos=pos,cik=cik,company=company,form=form,filed=fd,acc=Path(link).stem,
                 owner=Path(link).parent.name.zfill(10),pool=pool[cik]))
        check(count==text.count('|')//4-1,'count')
    candidates=[r for r in result if r['form'].startswith(('8-K','6-K','25-','NT 10','10-Q','10-K'))]
    selected=[r for r in candidates if r['cik'] in watched]
    print('days',len(result),len(candidates),[(watched[r['cik']],r['form'],r['index']) for r in selected],flush=True)
    docs={}
    for c in sorted({r['cik'] for r in selected}):
        name='CIK'+c+'.json'
        if not online:check((RAW0/name[:-5]/name).exists(),'offline')
        guard(RAW0,3<<30)
        RAW0.mkdir(parents=True,exist_ok=True)
        p=capture(RAW0,name)
        pins[str(p)]=sha(p)
        pins[str(p.parent/'receipt.json')]=sha(p.parent/'receipt.json')
        sets=read(p)['filings']['recent']
        for row in [x for x in selected if x['cik']==c]:
            a=row['acc']
            if a not in sets['accessionNumber']:continue
            i=sets['accessionNumber'].index(a)
            check(row['form']==sets['form'][i] and row['owner']==c,'joint or changed')
            rel=str(int(c))+'/'+a.replace('-','')+'/'+sets['primaryDocument'][i]
            record=dict(symbol=watched[c],acc=a,form=row['form'],items=sets['items'][i],filed=sets['filingDate'][i],
                accepted=sets['acceptanceDateTime'][i],path=rel)
            if row['form'].startswith(('8-K','6-K','NT 10')) and rel.endswith('.htm'):
                if not (RAW/rel).exists() and online:
                    time.sleep(.65)
                    fetch(rel)
                record['file']=verify_doc(rel)
            docs[a]=record
    doc=dict(program=sha(CODE),pins=pins,total=len(result),candidates=candidates,selected=selected,docs=docs,
      formal=False,returns_read=False,scope='仅按已知CIK查12月14、15日索引。联合申报、缺失CIK、登记更正、12月16日盘中信息及停复牌另核。')
    print(save_new(REPORT,doc))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'),external_output_lock(M/'历史每日索引.lock'):
        try:main(ap.parse_args().fetch)
        except Exception as e:
            if SUB.exists():save_new(SUB/('未取得-'+str(time.time_ns())+'.json'),dict(at=now(),error=type(e).__name__,status=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
            raise


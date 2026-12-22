"""Check full daily index dates following SEC bulk release for the short-line pool. No trading conclusions."""
import json,time,argparse
from collections import defaultdict
from status_extend_v321 import REPORT as PLUS
from status_filings_v321 import CURRENT,PACKAGE,verify,filings,ZipFile,re
from status_filings_v321 import PLAN,OUT,REG,seats,rows,RAW,verify_doc,fetch
from center import M,sha,check,guard,read,now,external_output_lock
from trial_v32 import bind
from daily_indexes import path,receipt,check_file,download
from receipt_security_v31 import BASE,capture
from evidence import save_new
from pathlib import Path
CODE=Path(__file__).resolve()
SUB=OUT/('状态正常复核-'+sha(CODE)[:12])
REPORT=SUB/'补查.json'
RAW0=BASE/('20261216-状态正常复核-'+sha(CODE)[:12])
def main(online):
    guard(SUB,4<<30)
    SUB.mkdir(exist_ok=True)
    pins,flagged=seats()
    bind(PLAN,'983f411954f08dd221904ca722487b5ff0d96d32056e24c6b4766654cb548925',pins)
    check(read(PLAN)['seats']==flagged,'map')
    bind(PLUS,'81b333613e6c282dd3fba8f621014cfaaa4094cac718e17bcdaabd70df7d6907',pins)
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','archive')
    top={(r['信号日'],r['永久ID'],r['代码']) for r in rows(CURRENT.parent/'逐席风险与依据.csv') if r['交易所状态']=='N'}
    selected=[]
    watched={}
    docs={}
    with ZipFile(PACKAGE) as z:
        for r in rows(REG.parent/'全池登记线索.csv'):
            d,sid,s,c=r['信号日'],r['永久ID'],r['代码'],r['CIK']
            if (d,sid,s) not in top:continue
            check(c and int(c),'missing issuer')
            if d=='2026-12-15':
                check(c not in watched,'shared issuer')
                watched[c]=s
            fs=[(a,f,i,t,ts,n) for a,f,i,t,p,ts,n,_ in filings(z,c,'') if '2026-10-01'<=t<=d]
            hit=[t for a,f,i,t,ts,n in fs if '3.01' in i or f.startswith(('25','NT 10'))]
            if hit:
                for a,f,i,t,ts,n in fs:
                    if not ('3.01' in i or f.startswith(('25','NT 10')) or (t>=min(hit) and f.startswith(('10-Q','10-K')))):continue
                    check(re.fullmatch(r'[\w.-]+\.htm',n),'name')
                    docs[a]=dict(symbol=s,acc=a,form=f,items=i,filed=t,accepted=ts,path=str(int(c))+'/'+a.replace('-','')+'/'+n)
    candidates=read(PLUS)['candidates']
    selected=[r for r in candidates if r['cik'] in watched]
    check(len(top)==80 and len(selected)==7 and len(docs)==13,'scope')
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
            docs[a]=record
    for a,r in docs.items():
        rel=r['path']
        check(re.fullmatch(r'[0-9]+/[0-9]{18}/[\w.-]+\.htm',rel),'path')
        p=RAW/rel
        if not p.exists() and online:
            guard(p,4<<30)
            check(not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists(),'partial')
            time.sleep(.7)
            fetch(rel)
        r['file']=verify_doc(rel)
        print(r['symbol'],r['form'],r['filed'],r['items'],flush=True)
    check(len(docs)==20,'count')
    print(save_new(REPORT,dict(program=sha(CODE),pins=pins,scope='N 状态 80 个证券日，十月起至信号日的 3.01、25、NT 10 与相应后续定期报告，短线补两日所列申报。只作事后核对。',selected=selected,docs=docs,formal=False,returns_read=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'),external_output_lock(M/'历史每日索引.lock'):
        try:main(ap.parse_args().fetch)
        except Exception as e:
            if SUB.exists():save_new(SUB/('未取得-'+str(time.time_ns())+'.json'),dict(at=now(),error=type(e).__name__,status=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
            raise


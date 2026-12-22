"""Archive SEC notifications for financial-status flags on the two existing trial lists. Not tradability."""
import argparse,re,sys,time
from zipfile import ZipFile
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from center import M,sha,check,read,guard,now,external_output_lock
from evidence import save_new
from class_watch_v321 import REPORT as CURRENT,REG
from exchange_status_v32 import REPORT as STATUS
from trial_v32 import task_check,bind,TARGET
from verify_trial_v32 import rows
from sec_snapshot import verify,PACKAGE,RECEIPT
from settlement_index_check import filings
from terminal_docs_v32 import RAW,verify_doc,fetch
CODE=Path(__file__).resolve()
OUT=TARGET/('交易所提示原件-'+sha(CODE)[:12])
PLAN=OUT/'定位.json'
PROOF=OUT/'原件.json'
def seats():
    task_check()
    pins={}
    sets=[]
    for p,h,n in [(CURRENT,'f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732','逐席风险与依据.csv'),
                   (REG,'20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122','全池登记线索.csv'),
                   (STATUS,'b23baef18cce0aa41736a41d95b803c03d09255132749fad2e7e35dbd43a386e','全池状态.csv')]:
        bind(p,h,pins)
        check(not read(p)['formal'] and not read(p)['returns_read'],'isolated')
        f=p.parent/n
        bind(f,read(p)['files'][n],pins)
        sets.append(rows(f))
    top,reg,changes=sets
    idx=lambda r:(r['信号日'],r['永久ID'],r['代码'])
    regs={idx(r):r for r in reg}
    alerts={idx(r):r for r in changes}
    check(len(regs)==len(alerts)==len(reg)==len(changes)==5283 and alerts.keys()==regs.keys() and len(top)==100,'coverage')
    flagged={}
    for row in top:
        d,sid,s=idx(row)
        status=row['交易所状态']
        a=alerts[idx(row)]
        check(a['状态']==status and a['目录时间']==row['目录时间'] and status in ('D','E','N'),'status')
        if status=='N':continue
        check(a['变动日']<=d and a['新状态'].startswith(status) and s not in flagged,'identity')
        flagged[s]=dict(d=d,sid=sid,cik=regs[idx(row)]['CIK'],status=status,rank=int(row['名次']),variant=row['榜单'],
           change=a['变动日'],day=a['目录时间'],reference=a['原件'],line=a['页内行'],scope=a['核对结果'])
    check(len(flagged)==15,'alerts')
    return pins,flagged
def make():
    pins,flagged=seats()
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','sec')
    pins[str(RECEIPT)]=sha(RECEIPT)
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    selected=[]
    with ZipFile(PACKAGE) as z:
        for sym,k in sorted(flagged.items()):
            cik=k['cik']
            for a,form,items,d,period,ts,doc,num in filings(z,cik,''):
                if not '2025-11-01'<=d<=k['d']:continue
                if not ((form.startswith('8-K') and ('3.01' in items or '3.03' in items)) or form.startswith(('NT 10','25-')) or
                        (form in ('6-K','6-K/A') and d>='2026-09-01')):continue
                check(re.fullmatch(r'[\w.-]+\.htm',doc) and re.fullmatch(r'\d{10}-\d\d-\d{6}',a),'file '+doc)
                cutoff='2026-11-30' if k['d']=='2026-11-30' else '2026-12-16'
                cutoff=datetime.fromisoformat(cutoff+'T16:00:01-05:00')
                check(datetime.fromisoformat(ts.replace('Z','+00:00'))<=cutoff,'late')
                selected.append(dict(symbol=sym,cik=cik,accession=a,form=form,items=items,filed=d,accepted=ts,number=num,
                    path=str(int(cik))+'/'+a.replace('-','')+'/'+doc))
    selected.sort(key=lambda r:r['accepted'],reverse=True)
    check(len(set(r['path'] for r in selected))==len(selected) and {r['symbol'] for r in selected}==set(flagged),'scope')
    return dict(code=sha(CODE),pins=pins,seats=flagged,filings=selected,formal=False,returns_read=False,
          scope='SEC 2026-12-12 归档，2025-11-01 至各信号日的 8-K 3.01、3.03、NT 10、25-类和 9 月以来 6-K。不覆盖归档后申报。仅事后原件核对，不作交易判断。')
def run(limit):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True)
    cfg=make()
    binding=save_new(PLAN,cfg)
    print(OUT,binding,len(cfg['filings']),flush=True)
    files={}
    attempts=0
    for row in cfg['filings']:
        rel=row['path']
        f=RAW/rel
        if not f.exists():
            if attempts>=limit:continue
            guard(f,4<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.htm.json').exists(),'incomplete')
            attempts+=1
            try:
                time.sleep(.65)
                fetch(rel)
            except Exception as e:
                save_new(OUT/('未取得-'+str(time.time_ns())+'.json'),dict(at=now(),rel=rel,error=type(e).__name__,status=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        files[rel]=verify_doc(rel)
        if len(files)%10==0:print('checked',len(files),flush=True)
    print('total',len(files),'requests',attempts,flush=True)
    if len(files)==len(cfg['filings']):
        print(save_new(PROOF,dict(plan=binding,files=files,formal=False,returns_read=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'SEC新增历史包.lock'):run(ap.parse_args().fetch_limit)


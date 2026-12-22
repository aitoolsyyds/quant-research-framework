"""Locate later periodic updates, including disclosures not classified as Item 3.01."""
from status_filings_v321 import *
from status_extend_v321 import REPORT as PLUS
SCRIPT=Path(__file__).resolve()
BASE=OUT/('后续申报-'+sha(SCRIPT)[:12])
LIST=BASE/'后续范围.json'
RESULT=BASE/'取件证据.json'
def run_extra(online):
    pins,flagged=seats()
    guard(BASE,4<<30)
    BASE.mkdir(exist_ok=True)
    bind(PROOF,'89f5377ee3d34ee38b31736c67d574bac756ba15cc8e4a5b191b991809e1ffde',pins)
    bind(PLAN,read(PROOF)['plan'],pins)
    bind(PLUS,'81b333613e6c282dd3fba8f621014cfaaa4094cac718e17bcdaabd70df7d6907',pins)
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','archive')
    work=[]
    filings0=read(PLAN)['filings']
    with ZipFile(PACKAGE) as z:
        for s,v in sorted(flagged.items()):
            dates=[f['filed'] for f in filings0 if f['symbol']==s and ('3.01' in f['items'] or (s=='NXAT' and f['filed']=='2026-11-17'))]
            seen={f['accession'] for f in filings0}
            for a,form,it,d,p,t,doc,n in filings(z,v['cik'],''):
                if not max(dates)<d<=v['d'] or a in seen:continue
                regular=form in ('10-Q','10-K','10-Q/A','10-K/A')
                if not regular and not (form.startswith('8-K') and ('8.01' in it or '7.01' in it)):continue
                check(re.fullmatch(r'[\w.-]+\.htm',doc),'doc')
                work.append(dict(symbol=s,accession=a,form=form,items=it,filed=d,accepted=t,path=str(int(v['cik']))+'/'+a.replace('-','')+'/'+doc))
    work.sort(key=lambda r:(r['form'].startswith('10-'),r['filed']),reverse=True)
    h=save_new(LIST,dict(program=sha(SCRIPT),pins=pins,scope='原包内晚于最新3.01或NXAT 11月17日的10-Q/K及修订、8-K 7.01或8.01主件，限各自信号日。',filings=work,formal=False,returns_read=False))
    print(h,len(work),flush=True)
    docs={}
    for r in work:
        rel=r['path']
        f=RAW/rel
        if not f.exists():
            if not online:continue
            guard(f,4<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.htm.json').exists(),'partial')
            try:
                time.sleep(.65)
                fetch(rel)
            except Exception as e:
                save_new(BASE/('未取得-'+str(time.time_ns())+'.json'),dict(rel=rel,at=now(),error=type(e).__name__,status=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        docs[rel]=verify_doc(rel)
    if len(docs)==len(work):print(save_new(RESULT,dict(plan=h,files=docs,formal=False,returns_read=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'):run_extra(ap.parse_args().fetch)


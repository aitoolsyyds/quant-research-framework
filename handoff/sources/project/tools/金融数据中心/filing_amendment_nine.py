"""Identify all earlier and later nine-month disclosures needed for the 12 annual-filing cases."""
import argparse,json,time,zipfile,ssl
from datetime import date,timedelta,datetime,timezone
from decimal import Decimal
from http.client import IncompleteRead
from urllib.error import URLError
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_timeline import OUT as CHAIN,FS,POLICY as BASE
from filing_amendment_family import SCOPE as FAMILY,PAIRS,PACKAGE,locate,retrieve,accepted,path,structure,retryable
from filing_amendment_facts import source
SCRIPT=Path(__file__)
OUT=WORK/'表单差异季度原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'覆盖.json'
REPORT=OUT/'原件.json'
TIMES=CHAIN/'时序-94.json'
POLICY=dict(BASE,目标='逐个验证表单差异中季度金额有变动的年度申报。保留全年数及全部相同起点、紧邻第四季的九个月金额。',范围='12 个原始季度与申报对。只据日期与标签选择证据。',判断规则='共同接受时点按申报号绑定。全年直接值、季值、同期累计值和后报的比较栏分别保留。仅为倒算试验，禁止替代直接披露。')
def freeze():
    c=read(FS);family=read(FAMILY);series=read(TIMES)
    check(sha(TIMES)=='fc700de8feef4f344512ee5b83ba3acde4a708bfe280c9bc3b2b2f1e53929d3c'
      and sha(FAMILY)==series['scope'] and family['facts']==sha(FS) and sha(source)==c['source']
      and sha(PAIRS)==family['pairs'] and sha(PACKAGE)==family['archive'] and sha(PLAN)==family['plan'],'前件')
    ids=[v['rid'] for v in c['rows'] if Decimal(v['candidate'])!=Decimal(v['raw_value'])]
    with connect() as db:
        db.read_parquet(str(PAIRS)).create_view('p')
        targets=dict(db.execute("select rid,ticker from p where form='10-K/A' and dimension='ARQ' and rid in (select unnest(?))",[ids]).fetchall())
    items={};requests={};timeline={v['rid']:v for v in series['series']}
    with zipfile.ZipFile(source) as z:
        for v in c['rows']:
            rid=v['rid']
            if rid not in targets:continue
            ev=timeline[rid]
            check(not ev['risk'] and ev['values'][ev['start']]==v['raw_value'] and ev['values'][ev['target']]==v['candidate'],'版本')
            record=json.loads(z.read('CIK'+v['cik']+'.json'),parse_float=Decimal)
            seq=record['facts'][v['ns']][v['tag']]['units'][v['currency']]
            end=date.fromisoformat(v['reportperiod']);nine=(date.fromisoformat(v['begin_day'])-timedelta(days=1)).isoformat()
            base,=[f for f in seq if f['accn']==v['acc'] and f['end']==str(end) and 350<=(end-date.fromisoformat(f['start'])).days+1<=380]
            rows=[]
            for j,x in enumerate(seq):
                if x.get('start')!=base['start'] or not (x['end']==nine or x['end']==str(end) and x['accn'] in (v['acc'],v['revised'])):continue
                requests[x['accn']]=v['cik']
                rows.append(dict(pos=j,acc=x['accn'],begin=x['start'],end=x['end'],kind='NINE' if x['end']==nine else 'YEAR',
                                 form=x['form'],filed=x['filed'],amount=str(x['val'])))
            items[str(rid)]=dict(request=v,lines=rows)
    tasks,missing=locate([dict(cik=cik,possible_id=k) for k,cik in requests.items()])
    check(len(items)==12 and len(ids)==95 and not missing and len(tasks)==len(requests),'分母')
    return dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,series=sha(TIMES),tasks=tasks,items=items,
       order=sorted(tasks,key=lambda k:(tasks[k]['cik']!='0000886163',k)),eligible=False)
def run(n):
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze();key=save_new(SCOPE,cfg);bind=key;count=0;files={}
    if n:check(not list(OUT.glob('停止-*')),'先核实故障')
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t)
        failures=sorted(OUT.glob('网关-'+k+'-*.json'))
        while not f.exists() and count<n and len(failures)<3:
            if failures:
                last=read(failures[-1])
                check((last['code'] in (502,503,504) or last.get('temporary')) and not last.get('retry'),'重试条件')
                wait=(30*len(failures))-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                if wait>0:time.sleep(wait)
            guard(f,5<<30);check(not any(a.exists() for a in (f,f.with_suffix('.part'),f.with_suffix('.txt.json'))),'未获完整文件')
            count+=1
            try:
                retrieve(t,bind)
                check(accepted(t)['same_length'] and structure(f.read_bytes(),k),'新件')
                if count%5==0:print(count,k,flush=True)
                break
            except Exception as e:
                retry=getattr(e,'headers',{}).get('Retry-After');code=getattr(e,'code',None)
                reason=e.reason if isinstance(e,URLError) else e
                eof=isinstance(reason,ssl.SSLEOFError) and reason.reason=='UNEXPECTED_EOF_WHILE_READING'
                safe=retryable(e) and not retry
                dst=OUT/(('网关-' if safe else '停止-')+k+f'-{len(failures)+1}.json')
                save_new(dst,dict(at=now(),binding=bind,scope=key,kind=type(e).__name__,code=code,eof=eof,retry=retry,temporary=bool(safe),received=len(e.partial) if isinstance(e,IncompleteRead) else None))
                if not safe:raise
                failures.append(dst)
        if f.exists():
            ref=accepted(t)
            check(ref['same_length'] and structure(f.read_bytes(),k),'完整性')
            files[k]=ref
    if len(files)==len(cfg['order']):print(save_new(REPORT,dict(scope=key,files=files,eligible=False)))
    print(key,len(files),len(cfg['order']),count)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=40,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)

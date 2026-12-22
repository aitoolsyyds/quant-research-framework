"""Find form-family disagreements without treating /A and a base report as equivalent."""
from pathlib import Path
from decimal import Decimal
from collections import Counter,defaultdict
import argparse,zipfile,json
from center import M,V,check,guard,read,sha,external_output_lock,now
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_documents import REPORT as DOCS,OUT as DIR,LEDGER,POLICY as BASE
from filing_amendment_facts import source
from filing_statement_siblings import PACKAGE,retrieve,accepted,structure
from filing_amendment_facts import OUT as FACTS,REPORT as RAW,TAGS
from filing_flow_delta import DATA as DELTA,PROOF as REPLAY
from filing_amendment_panel import OUT as PANEL,REPORT,GRID,CLOCK,FREEZE
from filing_amendment_usage import SCOPE as USAGE,PROOF
from filing_amendment_matrix import PAIRS,REPORT_OUT as CHECKS,BOUND
from filing_amendment_panel import USES
from filing_statement_siblings import path,locate
ALIAS="""select p.rid,p.cik,p.revised,p.form,p.filed,p.reportperiod,p.item,p.ns,p.tag,p.begin_day,p.currency,p.raw_value,
 p.ar,p.mr,f.form fact_form,f.pos fact_pos,f.raw_value candidate,p.clock_risk,p.ticker,p.acc,p.step_no,p.raw_time,p.stamp
 from p join f on p.cik=f.cik and p.revised=f.acc and p.tag=f.tag and p.ns=f.ns and p.begin_day=f.start_day
 and p.reportperiod=f.end_day and p.currency=f.unit and p.filed=f.filed
 where p.comparison='OTHER_CONTEXT' and p.form=f.form||'/A' order by rid"""
def select():
 with connect() as db:
  db.read_parquet(str(PAIRS)).create_view('p')
  db.read_parquet(list(read(BOUND)['refs'])).create_view('f')
  r=db.execute(ALIAS)
  fields=[c[0] for c in r.description]
  return [dict(zip(fields,row)) for row in r.fetchall()]

SCRIPT=Path(__file__)
OUT=WORK/'修订表单冲突原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'完整分母.json'
REPORT_OUT=OUT/'申报清单.json'
POLICY=dict(BASE,目标='寻找公司事实中表单缺少修订后缀的候选，验证 SEC 原始实例、申报头和接收时间。保留原严格匹配的结果，不更新原始数据。',
 判断规则='仅对原比较为 OTHER_CONTEXT 且完全相同报送号、注册号、申报日、币种、标准体系、标签及起止日的记录，筛出公司事实给出原表单名而索引给出其修订表单名的情形。需原始实例及独立语境复核。不能自动视为更正，不能跨主体。',
 失败恢复='优先复用原件，实际差异组在先。每次仅取缺失文件，异常时保留已提交项，先诊断再恢复。')
def freeze():
    cfg=read(BOUND);check(sha(DOCS)=='f0e87ef5589e1608602bf38badd2c3f1d1344e41b0461506a6f6b9c239b63fdb'
        and read(DOCS)['binding']['ledger']==sha(LEDGER) and sha(CHECKS)=='ef57dcb50c3d09a4ca40c7a8e281fbe6d6975f3084cea12d9905b8b9b690b579'
        and read(CHECKS)['binding']==sha(BOUND) and read(CHECKS)['source']==sha(PAIRS)
        and all(sha(Path(k))==h for k,h in cfg['refs'].items()) and cfg['plan']==sha(PLAN)
        and sha(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e'
        and sha(PACKAGE)==read(PROOF)['sec'],'绑定')
    rows=select();keys={r['revised']:r['cik'] for r in rows}
    tasks,missing=locate([dict(cik=c,possible_id=k) for k,c in keys.items()])
    check(len(rows)==len({v['rid'] for v in rows})==758 and len(keys)==len(tasks)==317 and not missing,'候选')
    by=defaultdict(list);changed=set()
    for r in rows:
        k=r['revised'];t=tasks[k];by[t['cik']].append(r)
        check(t['cik']==r['cik'] and t['filingDate']==r['filed'] and t['reportDate']==r['reportperiod']
            and t['acceptanceDateTime']==r['stamp'] and t['form']==r['form']==r['fact_form']+'/A','申报头')
    with zipfile.ZipFile(source) as z:
        for c,group in by.items():
            rec=json.loads(z.read('CIK'+c+'.json'),parse_float=Decimal)
            check(int(c)==int(rec['cik']),'CIK')
            for r in group:
                vals=rec['facts'][r['ns']][r['tag']]['units'][r['currency']]
                v=vals[int(r['fact_pos'])]
                check([v[n] for n in ('accn','start','end','filed','form')]==[r[n] for n in ('revised','begin_day','reportperiod','filed','fact_form')]
                  and Decimal(v['val'])==Decimal(r['candidate']),'事实位置')
                if Decimal(r['candidate'])!=Decimal(r['raw_value']):changed.add(r['revised'])
    refs={v['rid']:v['revised'] for d in read(LEDGER)['details'] for v in d['events']}
    use={r['revised'] for r in rows if r['rid'] in refs}
    check(use==set(read(DOCS)['pending']) and len(changed)==45,'样本反查')
    order=sorted(keys,key=lambda k:(k not in use,k not in changed,tasks[k]['size'],k))
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),docs=sha(DOCS),matrix=sha(CHECKS),
       source=sha(source),archive=sha(PACKAGE),tasks=tasks,rows=rows,order=order,changed=sorted(changed),usage=sorted(use),eligible=False)
def run(limit):
    guard(OUT,8<<30);OUT.mkdir(exist_ok=True,parents=True);cfg=freeze();key=save_new(SCOPE,cfg)
    check(read(SCOPE)==cfg,'范围')
    if limit:check(not list(OUT.glob('停止-*.json')),'先核停止')
    files={};n=0
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t)
        if n<limit and not f.exists():
            check(not f.with_suffix('.txt.json').exists() and not f.with_suffix('.part').exists(),'中断件')
            try:
                retrieve(t,key);n+=1
                if n%10==0:print(n,k,flush=True)
            except Exception as ex:
                save_new(OUT/('停止-'+k+'.json'),dict(at=now(),scope=key,code=getattr(ex,'code',None),kind=type(ex).__name__,
                  retry=getattr(ex,'headers',{}).get('Retry-After')))
                raise
        if f.exists():
            a=accepted(t);check(a['same_length'] and structure(f.read_bytes(),k),'原件')
            files[k]=a
    dst=REPORT_OUT if len(files)==317 else OUT/('申报清单-'+str(len(files))+'.json')
    result=dict(scope=key,files=files,eligible=False)
    print(key,save_new(dst,result),len(files),len(set(cfg['changed'])-files.keys()),flush=True);check(read(dst)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=317,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)

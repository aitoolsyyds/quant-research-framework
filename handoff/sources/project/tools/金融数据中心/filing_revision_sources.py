"""Freeze direct and interim SEC filings for every original-tag exception, with safe restart."""
import argparse,time
from collections import Counter
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check,now
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_q4_bridge import FIELDS,STATS,SUMMARY,YTD,ROWS
from filing_q4_replay import PROOF as VERIFY,POLICY as BASE
from filing_shift_sources import PACKAGE,RECEIPT,path,locate,acquire,accepted,SCRIPT as DOWNLOADER
SCRIPT=Path(__file__)
OUT=WORK/'原报标签冲突申报证据'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
PRIORITY=OUT/'负数申报.json'
ALL=OUT/'全部申报.json'
POLICY=dict(BASE,目标='逐一取得原报唯一同期间标签仅支持重述金额的全部申报和九个月累计对照。',
 范围='全部 280 个字段，252 份原始申报，及已配对的早期累计申报，按申报号去重。优先核原值为负的 20 个字段。负号仅决定取证顺序。',
 判断规则='核对 CIK、申报号、日期、表单、文件长度、正文、摘要及原始回执。先复用已核验的原件。支持按原件、累计对及实际使用月份回查。',
 失败恢复='无参核对现存文件。显式限制新取件，遇到失败、残件、限流或拒绝时保留现场，停止新请求。原始核验通过仅说明文件可读，未审财务证据不准用。',
 独立验收='重新核对实际表单、原文期间与金额单位、披露时间及引用。分开统计取件与业务核验。')
def scope():
    check(sha(VERIFY)=='9cbe41902c1ff17e2add10c2a1db962b1a1f24fceaa4784d60aeb03ea2ae52d8' and read(VERIFY)['source']==sha(SUMMARY)
        and sha(YTD)==read(SUMMARY)['files'][YTD.name] and sha(STATS)=='b415eb36e5e2769109b149e65269feb507cb70a5b273bb18700ef220cf1547d5'
        and sha(FIELDS)==read(STATS)['fields'] and sha(PACKAGE)==read(RECEIPT)['digest'],'来源')
    with connect() as db:
        for t,p in [('f',FIELDS),('y',YTD),('r',ROWS)]:db.read_parquet(str(p)).create_view(t)
        def rows(sql):
            cur=db.execute(sql)
            return [dict(zip([x[0] for x in cur.description],row)) for row in cur.fetchall()]
        selected=rows("""select ordinal,item,code,cik,acc,original_form,date,reportperiod,begin_day,tag,taxonomy_ns,unit,position_idx,
            old_value,mr_value,raw_value from f where support='MR_ONLY' order by ordinal,item""")
        earlier=rows("""select ordinal,item,cik,acc,interim_acc,filed_day,form_name,previous_period,start_day,annual_position,
           annual_sec,position_idx,interim_sec from y where support='MR_ONLY' order by ordinal,item,interim_acc""")
        uses=rows("""select f.ordinal,f.item,r.security_id,r.observation_date from f join r using(ordinal)
            where f.support='MR_ONLY' and (f.item<>'assets' or r.reads_assets) order by 1,2,3,4""")
    ids={};neg=set();cases={}
    for r in selected:
        k=r['acc'];ids[k]=(r['cik'],r['date'],r['original_form'])
        cases[r['ordinal'],r['item']]=r
        if r['old_value']<0:neg.add(k)
    check(len(ids)==252 and len(selected)==len(cases)==280 and len(earlier)==186 and
        {(v['ordinal'],v['item']) for v in uses}==set(cases) and len({(v['security_id'],v['observation_date']) for v in uses})==1236,'原表')
    for e in earlier:
        r=cases[e['ordinal'],e['item']]
        check(r['cik']==e['cik'] and r['acc']==e['acc'] and e['filed_day']<r['date'],'期间')
        k=e['interim_acc'];ids[k]=(e['cik'],e['filed_day'],e['form_name'])
        if r['old_value']<0:neg.add(k)
    tasks,missing=locate([dict(cik=v[0],possible_id=k) for k,v in ids.items()])
    check(not missing and len(tasks)==len(ids)==421 and len(neg)==32 and
          all((r['cik'],r['date'],r['original_form'])==ids[r['acc']] for r in selected) and
          all((r['cik'],r['filingDate'],r['form'])==ids[k] for k,r in tasks.items()),'原始索引')
    for e in earlier:check((e['cik'],e['filed_day'],e['form_name'])==ids[e['interim_acc']],'累计主体')
    order=sorted(tasks,key=lambda k:(k not in neg,tasks[k]['size'],k))
    return dict(snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),policy=POLICY,source=sha(VERIFY),input=sha(ROWS),downloader=sha(DOWNLOADER),
       index=sha(RECEIPT),archive=read(RECEIPT)['digest'],tasks=tasks,priority=sorted(neg),order=order,selected=selected,earlier=earlier,uses=uses,eligible=False)
def run(limit):
    guard(OUT,12<<30);cfg=scope()
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(SCOPE,cfg);data={};fetched=0
    if limit:check(not list(OUT.glob('失败-*.json')),'先复核失败原因')
    for k in cfg['order']:
        r=cfg['tasks'][k];p=path(r)
        if not p.exists():
            if fetched>=limit:continue
            try:
                guard(p,6<<30)
                acquire(r,binding);fetched+=1
            except Exception as e:
                save_new(OUT/('失败-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=binding,
                  reason=type(e).__name__,code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:130]))
                raise
        ref=accepted(r)
        check(ref['same_length'],'长度 '+k)
        data[k]=ref
        if len(data)%8==0:print('read',len(data),'new',fetched,flush=True)
        if len(data)==len(cfg['priority']) and set(data)==set(cfg['priority']):
            doc=dict(snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),binding=binding,files=dict(data),eligible=False)
            print('priority',save_new(PRIORITY,doc),flush=True);check(read(PRIORITY)==doc,'优先回读')
    if data.keys()==cfg['tasks'].keys():
        final=dict(snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),binding=binding,files=data,eligible=False)
        print('all',save_new(ALL,final));check(read(ALL)==final,'完整回读')
    print('checked',len(data),'remaining',len(cfg['tasks'])-len(data),'new',fetched,flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    limit=p.parse_args().fetch_limit
    check(0<=limit<=421,'范围')
    with external_output_lock(M/'机构持仓取证.lock'):run(limit)

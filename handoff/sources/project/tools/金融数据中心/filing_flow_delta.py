"""Bind additional SEC positions only to previously unmatched quarterly and annual fields."""
import tempfile,os
from datetime import date
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,RULE,WORK
from filing_flow_scan import FREEZE,REPORT,prepare,SCRIPT as SCAN
from filing_flow_replay import classify,label,tests,PROOF as FIRST,SCRIPT as CHECKER
from filing_flow_verify import PROOF as EXTRA,POLICY as BASE
from evidence import save_new
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'季度年度补充对照'/sha(SCRIPT)[:16]
DATA=OUT/'补充.parquet'
PROOF=OUT/'复验.json'
POLICY=dict(BASE,判断规则='限定原表无定位字段，精确连接主体候选、申报号、实际期末和标准流量标签，沿用原披露日、表单、币种、期间规则。按完整原键和字段保留增量，无候选位置保持初值。',
 独立验收='遍历原表每个字段，从增量 SEC 原位置独立重建所有候选、金额和状态。仅无定位项可改变，总数保持不变。',
 输出='仅补充匹配字段和对应状态。定位或数字一致不作正式可用证明。')
def run():
    guard(OUT,6<<30)
    cfg=read(FREEZE);old=read(REPORT);sec=read(EXTRA)['parts']
    check(sha(FIRST)=='66880f530a6ab123e6805e28800a64f741e15000e669812c5eb5994e198d211c' and
      sha(EXTRA)=='41e7a3e13b4318c40a6d3909aa1c7f9a5da504990187bfbb1db3b7983cde4ce7' and
      sha(REPORT)=='27f8d89a17e1cbfc6b1e64712f3218ffdcdc1a2a5070a4d1c267180cf41f5521' and
      sha(SCAN)==cfg['program'] and sha(CHECKER)==read(FIRST)['program'] and sha(FREEZE)==old['source'],'绑定')
    check(all(sha(Path(f))==h for g in (old['files'],cfg['raw'],sec) for f,h in g.items()),'文件')
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as staging:
        q=db.execute
        prepare(db,dict(raw=cfg['raw'],sec=sec))
        db.read_parquet(list(old['files']),hive_partitioning=False).create_view('w')
        ds=Path(staging)/DATA.name if not DATA.exists() else DATA
        if ds!=DATA:
            q("""copy (with hits as (
                select w.ticker,w.dimension,w.date,w.reportperiod,w.item,f.* exclude(item),
                    f.filed_day=w.date and f.form_name=w.original_form as reported,
                    case when w.dimension='ARQ' then span_days between 75 and 105 else span_days between 350 and 380 end as duration_ok,
                    f.unit=w.currency as money
                from w join facts f on f.cik=w.cik and f.acc=w.acc and f.item=w.item and f.end_day=w.reportperiod
            ), grouped as (
                select ticker,dimension,date,reportperiod,item,count(*) at_end,countif(reported) on_form,
                    countif(reported and duration_ok) in_window,countif(reported and duration_ok and money) n,
                    count(distinct amt) filter(where reported and duration_ok and money) n_values,
                    first(struct_pack(d:=start_day,t:=tag,ns:=taxonomy_ns,p:=position_idx,v:=raw_value,x:=amt))
                      filter(where reported and duration_ok and money) pick
                from hits group by 1,2,3,4,5
            ), chosen as (select g.* exclude(pick),case when g.n=1 then g.pick end v,w.ar,w.mr
                from grouped g join w using(ticker,dimension,date,reportperiod,item))
            select * exclude(v,ar,mr),v.d begin_day,v.t tag,v.ns ns,v.p pos,v.v raw_value,
                case when on_form=0 then 'FORM_DATE' when in_window=0 then 'DURATION' when n=0 then 'UNIT'
                  when n>1 and n_values=1 then 'DUPLICATE_VALUE' when n>1 then 'MULTIPLE' when ar is null then 'EMPTY_INPUT'
                  when ar=v.x then 'AR_MATCH' when mr=v.x then 'MR_ONLY' else 'OTHER' end as status
            from chosen order by 1,2,3,4,5) to ? (format parquet,compression zstd)""",[str(ds)]).fetchall()
        groups=defaultdict(list)
        for c,a,ns,t,u,i,start,end,day,form,x in q('select * from loc').fetchall():
            if start and end and label(t):
                span=(date.fromisoformat(end)-date.fromisoformat(start)).days+1
                groups[c,a,end,label(t)].append((day,form,u,span,start,t,ns,i,x))
        rows=q('select * from read_parquet(?)',[str(ds)]).fetchall()
        pending={r[:5]:r[5:] for r in rows}
        check(len(rows)==len(pending),'重复')
        before=Counter();added=Counter();codes=set();ids=set();mr_ids=set();mr_codes=set()
        for path in sorted(old['files']):
            for code,dim,pub,end,item,c,a,form,unit,ar,mr,status in q("""select ticker,dimension,date,reportperiod,item,cik,
                 acc,original_form,currency,ar,mr,status from read_parquet(?)""",[path]).fetchall():
                before[status]+=1
                if status=='MR_ONLY':mr_ids.add((c,a));mr_codes.add(code)
                vs=groups.get((c,a,end,item))
                if not vs:continue
                key=code,dim,pub,end,item
                ref=classify(dim,a,pub,form,unit,ar,mr,vs)
                check(status=='NO_LOCATOR' and pending.pop(key,None)==ref,'错配 '+str(key))
                added[ref[-1]]+=1;codes.add(code);ids.add((c,a))
                if ref[-1]=='MR_ONLY':mr_ids.add((c,a));mr_codes.add(code)
        check(not pending and before==old['counts'] and len(rows)==sum(added.values()),'覆盖')
        after=before+added;after['NO_LOCATOR']-=len(rows)
        check(sum(after.values())==2626068 and min(after.values())>=0,'总量')
        result=dict(program=sha(SCRIPT),first=sha(FIRST),extra=sha(EXTRA),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),
          base=sha(REPORT),data=sha(ds),cases=tests(),delta=len(rows),codes=len(codes),reports=len(ids),added=dict(added),
          before=dict(before),after=dict(after),mr_reports=len(mr_ids),mr_codes=len(mr_codes),eligible=False,corrected=0)
        if ds!=DATA:os.rename(ds,DATA)
        print(save_new(PROOF,result),len(rows),len(ids),len(codes),added,after,len(mr_ids),len(mr_codes))
        check(read(PROOF)==result and sha(DATA)==result['data'],'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

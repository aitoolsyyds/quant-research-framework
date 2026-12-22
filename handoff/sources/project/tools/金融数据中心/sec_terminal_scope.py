from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from sec_class_ledger import ROOT,lookup,inputs,table
from sec_unit_label_dates import REPORT as LBL,sources,EDGE,LOOK,FIX,LABEL
from sec_class_prices import SRC
DEST=OUT/'末日同类范围'
REPORT=DEST/'回查改码前的证券类型.json'
POLICY=dict(BASE,目标='由同日改码及退市反查被旧筛选遗漏的历史单位证券及既有试算。完整保留交易对价和历史持有人权利待核状态。',
 范围='全部31个末日观察和七个仅标记代码线索的编号在528批次的完整观察。包括更早的LEVYU。',
 输入='SEC历史原件、当时申报主体、前后分段、D007原包复核、实际试算、日期角色与旧复验队列。',
 判断规则='代码尾字母只触发调查。申报展示行、正文、合并前后主体及同日退市分开对照。保留不同CIK和不含代码的说明。缺独立交易日期不回填。',
 业务边界='不以最新公司直接归属旧证券。追加调查清单，不自动排除历史标的，不将后续缺报价视为无价值。',
 输出='申报定位、应查全期、实际值及原缺失、追加范围和回退键。',独立验收='以528批次原键回读，按交易日历与证券身份验证。双向差集不丢旧行，反查旧末日用途和完整分母。')
PROOF={
 'INAQU':[(1819035,'2021-02-11','8-K','INSU Units automatically separated')],
 'MCACU':[(1803914,'2020-10-01','8-K',None),(1803914,'2021-02-16','8-K','separate trading of Units and Rights of MCAC was terminated')],
 'CPAAU':[(1776661,'2020-09-08','8-K',None),(1776661,'2020-11-03','8-K','units ceased trading separately on NASDAQ on October 28, 2020')],
 'APXTU':[(1777921,'2020-11-23','8-K',None),(1777921,'2021-07-07','8-K','such units no longer exist')],
 'TMTSU':[(1822553,'2021-10-26','10-Q',None),(1822553,'2021-10-28','8-K',None),(1865631,'2021-10-28','8-K','Spartacus Acquisition Corporation')],
 'TACOU':[(1585583,'2014-03-31','10-K','Our Units, common stock and warrants are listed on NASDAQ under the symbols'),
          (1585583,'2015-07-02','8-K','units of the Company separated into their component parts')],
 'FGMCU':[(1906133,'2023-01-06','8-K',None),(1906133,'2023-08-31','8-K','FGMC Units and FGMC Warrants ceased trading')]}
def init(db):
    pins=inputs(db)
    sources(db,pins,[(LBL,'fa9d3ec445b01319a52dc895e49f862c22f048f8bf1d44639e0b9c985f838285',[('末日事件','events87'),('末日观察','last0'),('观察影响','hits')]),
      (EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('复验并集','previous0')]),
      (LOOK,'3f9d04aa5cc4c6c8c2ee20c81b82d6e86977b39f4b43435355710544e371a763',[]),
      (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab0')])])
    for p,h in [(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0'),(PACKAGE,read(RECEIPT)['digest'])]:
        check(sha(p)==h,'目录');pins[str(p)]=h
    q=db.execute
    target=dict(q("select old_sym,cik::int from events87 e join master m on e.id=m.permaticker and e.ticker=m.ticker and m.price_role='stocks' where risk='SYMBOL_ONLY'").fetchall())
    check(target.keys()==PROOF.keys(),'范围')
    q("""create temp table proofs(sym varchar,cik0 int,filing_day varchar,accepted varchar,form0 varchar,path0 varchar,
        method0 varchar,position0 int,evidence varchar,current_cik int,eligible boolean)""")
    with ZipFile(PACKAGE) as z:
        for s,keys in PROOF.items():
            for c,d,k,key in keys:
                item,=[v for v in lookup(z,c) if v[0]==d and v[1]==k and (ROOT/v[3]).exists()]
                p=ROOT/item[3];meta=p.with_suffix(p.suffix+'.json');rc=read(meta)
                check(rc['url']=='https://www.sec.gov/Archives/edgar/data/'+item[3] and rc['sha256']==sha(p),'申报原件')
                pins[str(p)]=sha(p);pins[str(meta)]=sha(meta)
                if key is None:
                    row,=table(p,s);check(row['title'].lower().startswith('units') and 'nasdaq' in row['market'].lower(),'展示行')
                    pos=row['index'];ev=' | '.join(row['cells']);method='UNIT_ROW'
                else:
                    x=clean(p.read_bytes().decode('utf8','replace'));pos=x.index(key)
                    ev=x[max(0,pos-210):pos+len(key)+155];method='BODY'
                    if s=='INAQU':check('INAQU' in ev,'正文')
                    if k=='10-K':check('LEVYU' in ev,'早期代码')
                q('insert into proofs values (?,?,?,?,?,?,?,?,?,?,false)',[s,c,d,item[-1],k,item[3],method,pos,ev,target[s]])
    scope=SRC/'范围.json';pins[str(scope)]=sha(scope);base=read(LOOK)['source']
    check(base[str(scope)]==pins[str(scope)],'冻结')
    for lane in ('price188','month56','price77','fiscal'):
        paths=[v['output']['path'] for v in read(scope)['files'].values() if v['lane']==lane]
        check(len(set(paths))==len(paths)==132,'月份')
        for k in paths:
            pins[k]=sha(Path(k));check(base[k]==pins[k],'旧输入')
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table investigate as select p.id,p.d,p.monthly,p.asof_day,p.cutoff_utc,i.sym,i.lo,i.hi,e.old_sym,e.dt,e.risk,
       e.dt=p.asof_day terminal,p.a_change,p.b_change,p.a_state,p.b_state,l.entry,l.exit_day,l.enter_state,l.exit_state,
       h.id is not null earlier_hit,
       case when e.risk<>'SYMBOL_ONLY' then e.risk when e.old_sym='TMTSU' then 'PRIOR_LEGAL_ENTITY'
         when e.old_sym='TACOU' then if(i.sym='LEVYU','PREDECESSOR_TEXT','SYMBOL_BRIDGE_REQUIRED')
         when e.old_sym='INAQU' then 'HISTORICAL_UNIT_TEXT' else 'SEC_COVER_AND_CLOSE' end basis,
       false eligible from events87 e join panel p using(id) join intervals i on i.id=p.id and p.asof_day>=i.lo and p.asof_day<i.hi
       join lab0 l on (l.id,l.d,l.monthly)=(p.id,p.d,p.monthly) left join hits h on (h.id,h.d,h.monthly)=(p.id,p.d,p.monthly)
       where e.u_hint and (e.risk='SYMBOL_ONLY' or p.asof_day=e.dt)""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(terminal),countif(asof_day>dt),countif(terminal and enter_state<>1)
       from investigate""")==[[1674,1674,31,0,0]],'观察')
    q("""create temp table requested as select *,unnest(if(monthly,['MOM12_1','GP_AT'],['ROC10','NATR14'])) purpose,
       unnest([a_change,b_change]) input_mask,unnest([a_state,b_state]) prior_state,'SHARADAR:'||id sid from investigate""")
    q("""create temp table actual as with f as (
       select security_id sid,observation_date d,cutoff_utc,'MOM12_1' purpose,modeled_return is not null valued,numerical_status flag from month56
       union all select security_id,observation_date,cutoff_utc,'ROC10',modeled_roc_pct is not null,numerical_status from price188
       union all select security_id,observation_date,cutoff_utc,'NATR14',modeled_natr_pct is not null,numerical_status from price77
       union all select security_id,observation_date,cutoff_utc,'GP_AT',modeled_ratio is not null,numerical_state from fiscal)
       select r.*,f.valued,f.flag,a.stage0 prior_stage from requested r join f using(sid,d,cutoff_utc,purpose)
       left join previous0 a using(id,d,purpose,asof_day)""")
    check(facts("""select count(*),count(distinct(id,d,purpose)),countif(terminal and prior_stage is null),
       countif(valued is distinct from (prior_state='PRESENT')) from actual""")==[[3348,3348,17,0]],'用途')
    q("""create temp table queue1 as select * from previous0 union all
       select id,d,asof_day,purpose,input_mask,basis,'END_EXPANSION' from actual where prior_stage is null""")
    check(facts("""select count(*),count(distinct(id,d,purpose)) from queue1""")==[[221866,221866]],'队列')
    check(facts("""select count(*) from ((select * from queue1 where stage0<>'END_EXPANSION' except all from previous0)
       union all (from previous0 except all select * from queue1 where stage0<>'END_EXPANSION'))""")==[[0]],'回退')
    q("""create temp table labels1 as select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,'PRIOR_DATE' reason,false eligible from hits
       union all select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,basis,false from investigate where not earlier_hit""")
    check(facts("select count(*)=count(distinct(id,d,monthly)),countif(eligible) from labels1")==[[True,0]],'收益分离')
    return dict(rollup=facts("""select basis,count(*),countif(valued),countif(prior_stage is null),countif(prior_stage is null and valued)
        from actual group by 1 order by 1"""),
       terminal=facts("select purpose,count(*),countif(prior_stage is null),countif(valued),countif(prior_stage is null and valued) from actual where terminal group by 1 order by 1"),
       missing=facts("select flag,count(*) from actual where not valued and prior_stage is null group by 1 order by 1"),
       labels=facts("select monthly,count(*),countif(reason<>'PRIOR_DATE'),countif(enter_state=1) from labels1 group by 1 order by 1"),
       totals=facts("select count(*),countif(valued) from actual where prior_stage is null"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原件核对','proofs','sym,cik0,filing_day,form0'),('整段反查','investigate','id,d,monthly'),('实际输入','actual','id,d,purpose'),('复验并集','queue1','id,d,purpose'),('收益待核','labels1','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

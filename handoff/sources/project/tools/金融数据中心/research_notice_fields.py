"""Locate material statement changes at the field and branch used by GP_AT. No ratio, correction or eligibility."""
import csv,json,zipfile
from decimal import Decimal
from collections import defaultdict
from research_notice_queue import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
    connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as QUEUE,DEST as U)
from research_notice_reverse import IE,MASTER,inputs
from issuer_scope import RAW
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'公告涉及的金额版本'
REPORT=DEST/'按实际引用复验.json'
CF=RAW/'companyfacts.zip'
SUB=Path(read(IE/'规则.json')['source']['path'])
POLICY=dict(BASE,目标='对全部通知复核键定位实际使用的总资产和毛利，并保留必要备选。禁止将季度流量和年累计混用。',
 范围='两路通知复核队列的全部月份。对必需分支逐项核验。按报告原行只读一次原始SEC档案。年度与季度分开，资产只对各分支最后一季或年末生效。',
 输入='冻结引用、财报投影、候选主体、SEC Companyfacts与submissions全部成员。只用USD、us-gaap报告期完全匹配的资产与直接毛利标签，不按净利润替代。',
 判断规则='以前一同维度财政期唯一已披露截止日的次日确定流量起点。原报对齐申报日，另列后续修订和比较列。接收不晚于模型截止且登记日不在观察日之后才列作待核，实际到达另证。只凭时间相交不表示修订已生效。',
 输出='每个实际分支、必要备选和总资产角色，原值、同日版本、后续与截止后版本及档号。变动按字段区分，不反推历史。',
 业务边界='同CIK不代表同会计主体，比较列不代表错误。SEC原始标签可能为隐藏值或更正列。来源缺失、多重取值、期间不清、实际可见性另核。不得用未报警替代验收。',
 核验依据='SEC原始JSON成员、数组位置、标签、单位、申报号与申报时间。后续变动及高风险共性需回到财报原件。',
 独立验收='从原始引用按期间最大值复算资产角色，逐观察确认影响及时间分类。按财报原件复验代表性差异。',
 完成条件='每个必需引用均可追溯，全部风险键覆盖。未证项继续保留，不写回已冻结记录。')
def bind(db):
    paths,facts,refs=inputs()
    pins={QUEUE:'ef657416345aa0a231498c7c9ac2fde071827e17586620435f85e286697264aa',
          CF:'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',
          SUB:'ea44648ff0614a20e4cafb9d82b1db265a1e609f1c3b06f590e230d3e44db0cd'}
    for k,v in read(QUEUE)['files'].items():pins[U/k]=v
    check(all(sha(p)==h for p,h in pins.items()),'复核依据漂移')
    for k,p in [('y',str(U/'逐月索引.parquet')),('r',str(U/'报告影响.parquet')),('m',str(MASTER)),('t',paths),('f',facts)]:
        db.read_parquet(p,hive_partitioning=False).create_view(k)
    return {**refs,**{str(p):h for p,h in pins.items()}}
def roles(db):
    q=db.execute
    q("""create temp table roles as with a as (
       select t.security_id,observation_date d,cutoff_utc cut,route,dim,review_state,
        if(dim='ARQ',quarter_ordinals,annual_ordinals) source_rows from t join y on t.security_id=y.security_id and y.d=t.observation_date,
        unnest(required) l(dim) where dependencies>0 and t.numerical_state='FINITE')
       select a.* exclude(source_rows), e.idx, e.idx=source_rows[-1] anchor_row,route=dim direct,
          exists(select 1 from r where r.security_id=a.security_id and r.d=a.d and r.idx=e.idx) flagged
       from a, unnest(source_rows) e(idx)""")
    check(q("""select count(*),count(distinct (security_id,d)),count(distinct(security_id,d,idx)),
      countif(direct and anchor_row),countif(not direct and anchor_row) from roles""").fetchall()==[(17007,4334,17007,4334,328)],'范围')
    check(not q('select security_id,d,idx from r except select security_id,d,idx from roles').fetchall(),'未归因引用')
    q("""create temp table used as with s as (
        select distinct f.*,m.cik,m.cik_size from f join (select distinct security_id,idx,dim from roles) a
          on f.ordinal=a.idx and f.dimension=a.dim and f.security_id=a.security_id join m on m.security_id=f.security_id),
        prior as (select s.ordinal,count(distinct p.reportperiod) hits,max(p.reportperiod) prev
         from s join f p on p.security_id=s.security_id and p.dimension=s.dimension and p.date<=s.date
          and p.reportperiod<s.reportperiod and p.fiscalperiod=
           case when s.dimension='ARY' then (left(s.fiscalperiod,4)::int-1)::varchar||'-FY'
           when right(s.fiscalperiod,1)='1' then (left(s.fiscalperiod,4)::int-1)::varchar||'-Q4'
           else left(s.fiscalperiod,6)||(right(s.fiscalperiod,1)::int-1)::varchar end group by 1)
        select s.*,case when hits=1 and (case when dimension='ARY' then reportperiod::date-prev::date between 350 and 381
           else reportperiod::date-prev::date between 75 and 106 end) then (prev::date+1)::varchar end start_day
        from s left join prior using(ordinal)""")
    check(q('select count(*),count(distinct ordinal),countif(currency!=\'USD\' or cik is null) from used').fetchall()==
        [(q('select count(distinct idx) from roles').fetchall()[0][0],q('select count(distinct idx) from roles').fetchall()[0][0],0)],'来源')
    check(not q("""select roles.security_id,d,dim from roles join used u on idx=u.ordinal and roles.security_id=u.security_id
        group by roles.security_id,d,dim having max(reportperiod)<>max(reportperiod) filter (anchor_row)""").fetchall(),'资产角色')
def extract(db,tmp):
    targets=defaultdict(set)
    for cik,end in db.execute('select distinct cik,reportperiod from used').fetchall():targets[cik].add(end)
    missing=[];found=0
    p=tmp/'rows.csv'
    with p.open('w',newline='') as out,zipfile.ZipFile(CF) as w,zipfile.ZipFile(SUB) as z:
        emit=csv.writer(out).writerow
        emit('cik field unit pos v begin_day end_day acc form filed member line received doc sub_date sub_form'.split())
        for cik,ends in sorted(targets.items()):
            name='CIK'+cik+'.json'
            if name not in w.NameToInfo:missing.append(cik);continue
            facts=json.loads(w.read(name),parse_float=Decimal)
            check(int(facts['cik'])==int(cik),'主体')
            items=[]
            for field in ['Assets','GrossProfit']:
                for pos,x in enumerate(facts['facts'].get('us-gaap',{}).get(field,{}).get('units',{}).get('USD',[])):
                    if x['end'] in ends and x['form'] in ('10-Q','10-Q/A','10-K','10-K/A','20-F','20-F/A','40-F','40-F/A'):
                        items.append([cik,field,'USD',pos,x['val'],x.get('start'),x['end'],x['accn'],x['form'],x['filed']])
            a={};need={r[7] for r in items}
            if need and name in z.NameToInfo:
                m=json.loads(z.read(name));check(int(m['cik'])==int(cik),'申报人')
                for nm in [name]+[r['name'] for r in m['filings']['files']]:
                    b=m['filings']['recent'] if nm==name else json.loads(z.read(nm))
                    for i,acc in enumerate(b['accessionNumber']):
                        if acc not in need:continue
                        check(acc not in a,'多份索引')
                        a[acc]=[nm,i,b['acceptanceDateTime'][i],b['primaryDocument'][i],b['filingDate'][i],b['form'][i]]
            for rec in items:emit(rec+a.get(rec[7],[None]*6))
            found+=len(items)
    db.execute("create temp table src as select * from read_csv(?,all_varchar=true,header=true)",[str(p)])
    p.unlink()
    return [len(targets),found,missing]
def classify(db):
    q=db.execute
    q("""create temp table versions as select u.ordinal idx,s.*,coalesce(sub_date=filed and sub_form=form
         and try_cast(received as timestamptz) is not null,false) linked
         from src s join used u on s.cik=u.cik and end_day=u.reportperiod
         and ((field='Assets' and begin_day is null) or (field='GrossProfit' and begin_day=u.start_day))""")
    q("""create temp table fields as with a as (
        select l.*,u.ticker,u.reportperiod,u.date filed,u.cik,u.cik_size,u.start_day,k.field,
        nullif(if(k.field='Assets',u.assets,u.gp),'') original from roles l join used u on u.ordinal=l.idx,
        (values ('GrossProfit'),('Assets')) k(field) where field='GrossProfit' or anchor_row),
      b as (select a.*,v.acc,v.v,v.form,v.filed pub,v.linked,
          v.linked and v.filed<=a.d and v.received::timestamptz<=cut::timestamptz by_cut,
          v.v::decimal(38,8)<>original::decimal(38,8) diff
          from a left join versions v using(idx,field))
      select * exclude(acc,v,form,pub,linked,by_cut,diff),
       count(acc) total,count(*) filter (where pub=filed and by_cut) original_hits,
       count(*) filter (where pub=filed and by_cut and not diff) same_value,
       count(*) filter (where pub=filed and by_cut and diff) other_value,
       count(*) filter (where pub>filed and by_cut and diff) later_difference,
       count(*) filter (where pub>filed and by_cut and diff and ends_with(form,'/A')) amendment_difference,
       count(*) filter (where pub>filed and linked and not by_cut and diff) future_difference,
       count(*) filter (where not linked) unlinked from b group by all""")
    check(q("""select count(*),countif(field='Assets' and direct),countif(field='Assets' and not direct),
       countif(field='GrossProfit' and direct) from fields""").fetchall()==[(21669,4334,328,15695)],'字段分母')
    q("""create temp table report as select security_id,d,review_state,
     bool_or(direct and later_difference>0) revision,
     bool_or(direct and amendment_difference>0) amendment,
     bool_or(direct and other_value>0) discrepancy,
     bool_or(direct and future_difference>0) after_cut,
     bool_or(not direct and later_difference>0) fallback_revision,
     bool_and(not direct or (same_value>0 and other_value=0)) exact_sources,
     bool_or(unlinked>0) missing_link,false eligible from fields group by all""")
    check(q("""select count(*) from report where revision is null or amendment is null or discrepancy is null
       or after_cut is null or fallback_revision is null or exact_sources is null or missing_link is null""").fetchall()==[(0,)],'状态不可空')
    check(not q("""select security_id,d from report where exact_sources except select security_id,d from fields
       where direct group by 1,2 having count(*)=count(*) filter (where same_value>0 and other_value=0)""").fetchall(),'缺证误计')
    stats={}
    for k,s in [('fields','select field,direct,count(*),countif(same_value>0),countif(other_value>0),countif(later_difference>0),countif(amendment_difference>0),countif(future_difference>0),countif(total=0) from fields group by all order by 1,2'),
                ('months','select count(*),countif(revision),countif(amendment),countif(discrepancy),countif(after_cut),countif(fallback_revision),countif(exact_sources),countif(missing_link) from report'),
                ('reports','select count(*),countif(start_day is null) from used')]:
        stats[k]=[list(x) for x in q(s).fetchall()]
    return stats
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=bind(db);roles(db)
        scope=extract(db,Path(tmp));stats=classify(db)
        files=persist(db,Path(tmp),[('实际字段','fields','security_id,d,idx,field'),('申报值','versions','idx,field,pos'),('观察','report','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,scope=scope,
          policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),scope[:2],stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()

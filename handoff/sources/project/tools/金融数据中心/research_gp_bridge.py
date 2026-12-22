"""Match Q4 inputs from independently reported FY and nine-month flows. Keep the distinction from direct evidence."""
from collections import defaultdict
from decimal import Decimal
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_packages import persist
from research_gp_fields import REPORT as FIELDS,DEST as F,BATCH,ORIGINAL,VERSION,PROOF,REVENUE,COST,POLICY as BASE
from research_gp_annual import DEST as YEAR
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'第四季差额'
REPORT=DEST/'累计与全年核对.json'
POLICY=dict(BASE,目标='对只缺第四季直接比对的观察，按同一发行人的年度与九个月累计报表核验流量。绝不替换旧输入。',
 范围='150088个已出值季度分支月末，单列43305个其余三季与资产直接对上的键。全部不符合推导条件的保留。',
 判断规则='仅用原季报和年报共同币种、同年度、同主体、同一分类标签及单一数值。前三季累计及年度值各自同时与原财报键相符，SEC两端差额与原第四季一致，且无直接金额冲突才能标为差额一致。另查接收和引用顺序。',
 输出='按键标记直接对照或两期差额，未解留存。按季度保留每个标签、申报及原始位置。绝不发放正式用途。',
 业务边界='多值、表单变化和主体变化不自动选取。两端同一标签不能排除年报重列、定义变动或单位错误，金额对账水平与可用资格分开报告。',
 独立验收='逐项重放四季和九个月差额，独立核对原行来源、候选总量及观察分母。')
def build(db,refs):
    pins=read(PROOF)['source'];q=db.execute
    q("set timezone='UTC'")
    for k,folder,name in [('uses',F,'原行用途'),('trace',F,'逐月字段'),('b',BATCH,'输入与季包'),('l',BATCH,'申报定位'),
          ('ay',YEAR,'季度年度关系'),('ev',ORIGINAL,'原报时间引用')]:
        p=folder/(name+'.parquet');h=read(FIELDS)['files'][p.name] if folder==F else pins[str(p)]
        check(sha(p)==h,'对照版本');refs[str(p)]=h
        db.read_parquet(str(p)).create_view(k)
    files=sorted(k for k in pins if k.endswith('/hits.parquet'))
    check(len(files)==71 and all(sha(Path(k))==pins[k] for k in files),'原件')
    db.read_parquet(files,filename=True).create_view('num')
    q("""create temp table direct as select c.idx,c.adsh,c.package,c.period,c.form,e.received_from
      from l c join ev e on e.idx=c.idx and e.accession=c.adsh and e.form=c.form join b on b.idx=c.idx
      where c.via='SEC_ID' and c.same_cik and c.same_day and c.same_end and c.nciks='1' and b.candidates=1 and
      not e.amended and not e.clock_conflict and not e.multiple_versions and e.subjects=1 and e.received_from is not null""")
    q("""create temp table spans as select a.idx,a.ids,x.security_id,x.currency,x.cik,x.fiscalperiod,x.revenue,x.cor,
      y.revenue annual_rev,y.cor annual_cost,f.adsh fy_doc,n.adsh ytd_doc,f.period fy_end,n.period ytd_end,
      f.package fy_pkg,n.package ytd_pkg,f.received_from fy_received,n.received_from ytd_received
      from ay a join b x on x.idx=a.idx join b t on t.idx=a.ids[4] join b y on y.idx=a.ids[1]
      join direct f on f.idx=a.idx and f.form='10-K' and f.adsh=a.accession
      join direct n on n.idx=t.idx and n.form='10-Q'
      where a.finding='ALIGNED' and x.used_count>0 and t.risk='BATCH' and y.risk='BATCH'
      and x.security_id=t.security_id and y.security_id=x.security_id and x.currency=t.currency and x.currency=y.currency
      and x.cik=t.cik and x.cik=y.cik and x.cik!='' and x.filed=y.filed and y.reportperiod=x.reportperiod
      and x.candidates=1 and y.candidates=1 and t.fiscalperiod=a.fy||'-Q3' and y.fiscalperiod=a.fy||'-FY'
      and n.received_from<f.received_from and f.received_from<=x.first_used""")
    q("""create temp table raw as with src as (
       select idx,fy_doc adsh,fy_end ddate,fy_pkg package,'4' qtrs,currency from spans
       union all select idx,ytd_doc,ytd_end,ytd_pkg,'3',currency from spans),
       tags as (select regexp_extract(filename,'/([0-9]{4}q[1-4])/hits.parquet$',1) package,adsh,ddate,qtrs,
       num_line,tag,version,uom,value,footnote,if(tag in ?,'rev','cost') part
       from num where tag in ? and qtrs in ('3','4') and coalesce(coreg,'')='' and coalesce(segments,'')=''
       and split_part(version,'/',1)='us-gaap')
       select src.idx,t.*,case when regexp_full_match(value,'-?[0-9]+([.][0-9]{1,4})?') then value::decimal(38,4) end amount
       from src join tags t using(package,adsh,ddate,qtrs) where src.currency=t.uom""",
        [REVENUE,[k for k in REVENUE+COST if k not in ('SalesRevenueGoodsNet','SalesRevenueServicesNet')]])
    check(not q("select 1 from raw where amount is null and value!='' limit 1").fetchall(),'数值')
    q("""create temp table pair as select idx,part,min(tag) tag,min(amount) filter(qtrs='4') fy,
       min(amount) filter(qtrs='3') ytd from raw group by idx,part having count(*)=2 and count(amount)=2
       and count(distinct qtrs)=2 and count(distinct tag)=1 and count(distinct version)=1""")
    q("""create temp table crosswalk as select s.*,r.tag rev_tag,c.tag cost_tag,r.fy fy_rev,r.ytd ytd_rev,c.fy fy_cost,c.ytd ytd_cost,
       case when r.tag is null or c.tag is null then 'NO_UNIQUE_PAIR'
            when r.fy!=annual_rev::hugeint or c.fy!=annual_cost::hugeint then 'ANNUAL_DIFFERENCE'
            when r.fy-r.ytd!=revenue::hugeint or c.fy-c.ytd!=cor::hugeint then 'YTD_DIFFERENCE'
            else 'PAIR_EQUAL' end finding,false eligible
       from spans s left join pair r on r.idx=s.idx and r.part='rev' left join pair c on c.idx=s.idx and c.part='cost'""")
    q("""create temp table result as with split as (select security_id,d,
       bool_and(flow_match) filter(right(fiscalperiod,2)!='Q4') three_ok,
       max(idx) filter(right(fiscalperiod,2)='Q4') idx from uses where route='ARQ' group by 1,2)
       select t.security_id,t.d,t.cutoff,s.idx,t.direct_match,s.three_ok,t.last_asset,t.flow_diff,x.finding,
       s.three_ok and t.last_asset and not t.direct_match candidate,
       coalesce(candidate and t.flow_diff=0 and x.finding='PAIR_EQUAL' and x.fy_received<=t.cutoff,false) extra,false eligible
       from trace t join split s using(security_id,d) left join crosswalk x on x.idx=s.idx""")
def replay(db):
    q=lambda s:db.execute(s).fetchall()
    rows=defaultdict(list)
    for idx,component,tag,version,duration,val in q('select idx,part,tag,version,qtrs,value from raw'):
        rows[idx,component].append((tag,version,duration,val))
    verify=0
    for idx,rev,cost,ar,ac,finding in q('select idx,revenue,cor,annual_rev,annual_cost,finding from crosswalk'):
        valid=True
        for part,amount,annual in [('rev',rev,ar),('cost',cost,ac)]:
            values=sorted(rows[idx,part])
            if (len(values)!=2 or values[0][:2]!=values[1][:2] or [x[2] for x in values]!=['3','4'] or
                 not all(v[-1] for v in values) or Decimal(values[0][-1])!=int(annual)-int(amount) or
                 Decimal(values[1][-1])!=int(annual)):valid=False
        check(valid==(finding=='PAIR_EQUAL'),'九个月差额')
        verify+=1
    summary=list(q("""select count(*),count(distinct (security_id,d)),countif(direct_match),countif(candidate),
       countif(extra),count(distinct idx) filter(extra),countif(eligible) from result""")[0])
    check(summary[:4]==[150088,150088,2702,43305] and summary[-1]==0 and verify==q('select count(distinct idx) from spans')[0][0],'观察分母')
    return summary,[list(x) for x in q("select finding,count(*) from crosswalk group by 1 order by 1")]
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    h='3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a'
    check(sha(FIELDS)==h and sha(PROOF)==read(FIELDS)['source'][str(PROOF)],'依赖')
    refs={str(FIELDS):h,str(PROOF):sha(PROOF)}
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        build(db,refs);stats,counts=replay(db)
        files=persist(db,Path(tmp),[('双期申报','raw','idx,qtrs,num_line'),('年度与累计','crosswalk','idx'),('逐月补充证据','result','security_id,d')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,policy=POLICY,source=refs,files=files,
          columns=['rows','unique','direct','candidate','additional','additional_sources','eligible'],stats=stats,counts=counts,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回执')
        print(REPORT,sha(REPORT),stats,counts)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()

"""Enumerate every original quarterly and annual amount against the frozen SEC locator corpus."""
import os,tempfile,argparse
from pathlib import Path
from collections import Counter
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,WORK,RULE
from normalize import connect
from filing_versions_used import BIND
from filing_versions_facts import BINDING
from filing_period_index import Z
from filing_split_check import PROOF,POLICY as BASE
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'季度年度原表三项金额覆盖'/sha(SCRIPT)[:16]
FREEZE=OUT/'依据.json'
REPORT=OUT/'分区.json'
TAGS=dict(revenue=['Revenues','Revenue','SalesRevenueNet','RevenueFromContractWithCustomerExcludingAssessedTax',
 'RevenueFromContractWithCustomerIncludingAssessedTax'],cor=['CostOfGoodsAndServicesSold','CostOfRevenue','CostOfSales','CostOfGoodsSold'],
 gp=['GrossProfit'])
POLICY=dict(BASE,目标='检查全部 ARQ、ARY 收入、销售成本及毛利与 SEC 既有定位语料是否可对照，无上市状态或地区限制。',
 范围='原始季度 688002、原始年度 187354，三个字段共 2626068 处。冻结 37 个分区和 16 个 SEC 定位分区，不把非原始维度视为额外独立证据。',
 输入='数据快照原始金额、资产位置引用的申报索引候选、既有原报 SEC Companyfacts 定位、同代码同实际期末 MR 对照。SEC 定位仅覆盖先前选定申报，不代表全部公开文件。',
 判断规则='只比较相同候选 CIK、申报号、截止日期、表单、披露日、币种、标准标签的流量候选。期间长度季度 75 至 105 天、年度 350 至 380 天只作筛查。记录同一字段全部候选数、起始日期、金额与位置；多个候选不按接近程度选择。',
 业务边界='候选身份、会计口径、历史可用时点、金额精度和单位仍需独立核验。无覆盖不等同缺报。不得据此修正或认证任何字段，禁止用当前 MR 替换 AR。',
 输出='按完整原始键加字段保存每个状态、原值、MR 对照、候选数量和单一定位。复数定位通过依据中只读分区按键和标签重取。',
 独立验收='按原始记录和 SEC 位置独立枚举每个候选，用十进制金额逐项复算状态、覆盖、金额和重复位置。用五个已核对原表及反向示例做对照。',
 失败恢复='每个分区单独原子提交。重跑先校验绑定和已完成的分区，不尝试恢复临时文件。')
def config():
    check(sha(PROOF)=='433033f8cca3036d543b8d38f54a43dc295a4c114174430c3ce04a991ea5d5ea' and
      sha(BIND)=='9d402faaff030f8b274c78cc2f0308e8406ffb635eff19b73112492bbe7edbec' and
      sha(BINDING)=='6c250c3239b62da0c3dcbde6bc1f667198028c5fefc70176bd92c5b18495abe2' and
      sha(Z)==read(BINDING)['index'],'依据')
    raw=read(BIND)['parts'];mapped=read(Z)['parts'];loc=read(BINDING)['loc']
    sec={s:read(Path(s).with_name('回读.json'))['file'] for s in loc.values()}
    check(len(raw)==len(mapped)==37 and len(sec)==16 and all(sha(Path(k))==v for g in (raw,mapped,sec) for k,v in g.items()),'来源')
    check(all(Path(k).parent.name=='year='+Path(t).parent.name for k,t in zip(sorted(raw),sorted(mapped),strict=True)),'分区')
    return dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,tags=TAGS,control=sha(PROOF),
       raw=raw,mapped=mapped,sec=sec,denominator={'ARQ':688002,'ARY':187354},eligible=False)
def prepare(db,c):
    db.read_parquet(list(c['raw']),hive_partitioning=False).create_view('src')
    db.read_parquet(list(c['sec']),hive_partitioning=False).create_view('loc')
    q=db.execute
    q("""create temp table mr as select ticker,reportperiod,'A'||right(dimension,2) as dimension,fiscalperiod,
       nullif(revenue,'')::bigint revenue,nullif(cor,'')::bigint cor,nullif(gp,'')::bigint gp
       from src where dimension in ('MRQ','MRY')""")
    check(q('select count(*),count(distinct(ticker,reportperiod,dimension)) from mr').fetchall()[0]==(929880,929880),'MR')
    q('create temp table tags(item varchar,tag varchar)')
    db.executemany('insert into tags values (?,?)',[(k,v) for k,l in TAGS.items() for v in l])
    q("""create temp table facts as select l.cik,l.acc,l.end_day,l.filed_day,l.form_name,l.unit,l.start_day,l.taxonomy_ns,l.tag,
        l.position_idx,raw_value,l.raw_value::decimal(38,8) amt,t.item,
        (l.end_day::date-l.start_day::date)+1 span_days
        from loc l join tags t on l.tag=t.tag where l.start_day is not null""")
    check(q("select count(*) from facts where not regexp_full_match(raw_value,'[-+]?[0-9]+(\\.[0-9]{1,8})?')").fetchall()[0]==(0,),'小数表示')
def batch(db,raw,mp,dest):
    q=db.execute
    db.read_parquet(raw,hive_partitioning=False).create_view('r',replace=True)
    db.read_parquet(mp,hive_partitioning=False).create_view('m',replace=True)
    n=q("select count(*) from r where dimension in ('ARQ','ARY')").fetchall()[0][0]
    q("""create or replace temp table base as
      select row_number() over(order by r.ticker,r.date,r.reportperiod,r.dimension) rid,
        r.ticker,r.dimension,r.date,r.reportperiod,r.fiscalperiod,m.security_id,m.cik,m.possible_id acc,m.original_form,
        m.currency,m.link_state,m.amendments,b.fiscalperiod mr_fiscal,
        nullif(r.revenue,'')::bigint revenue,nullif(r.cor,'')::bigint cor,nullif(r.gp,'')::bigint gp,
        b.revenue mr_revenue,b.cor mr_cor,b.gp mr_gp
      from r join m using(ticker,dimension,date,reportperiod) left join mr b using(ticker,dimension,reportperiod)
      where r.dimension in ('ARQ','ARY') and m.field='assets'""")
    check(q('select count(*),count(distinct(ticker,dimension,date,reportperiod)) from base').fetchall()[0]==(n,n),'原键')
    q("""create or replace temp table lines as
      select b.* exclude (revenue,cor,gp,mr_revenue,mr_cor,mr_gp), v.*
      from base b cross join lateral (values ('revenue',b.revenue,b.mr_revenue),('cor',b.cor,b.mr_cor),('gp',b.gp,b.mr_gp)) v(item,ar,mr)""")
    q("""create or replace temp table matches as
       with hits as (select b.rid,b.item,f.start_day,f.tag,f.taxonomy_ns,f.position_idx,f.raw_value,f.amt,
          f.filed_day=b.date and f.form_name=b.original_form same_report,
          case when b.dimension='ARQ' then f.span_days between 75 and 105 else f.span_days between 350 and 380 end span_ok,
          f.unit=b.currency same_unit
          from lines b join facts f on f.cik=b.cik and f.acc=b.acc and f.item=b.item and f.end_day=b.reportperiod)
       select rid,item,count(*) same_end,countif(same_report) same_report,countif(same_report and span_ok) period_rows,
          countif(same_report and span_ok and same_unit) candidates,
          count(distinct amt) filter(where same_report and span_ok and same_unit) different_amounts,
          first(struct_pack(begin_day:=start_day,tag:=tag,ns:=taxonomy_ns,pos:=position_idx,val:=raw_value,amount:=amt))
            filter(where same_report and span_ok and same_unit) pick
          from hits group by rid,item""")
    q("""copy (with joined as (select b.* exclude(rid),
       coalesce(same_end,0) at_end,coalesce(same_report,0) on_form,coalesce(period_rows,0) in_window,
       coalesce(candidates,0) n,coalesce(different_amounts,0) n_values,
       case when candidates=1 then pick end chosen from lines b left join matches using(rid,item))
       select * exclude(chosen),chosen.begin_day begin_day,chosen.tag tag,chosen.ns ns,chosen.pos pos,chosen.val raw_value,
       case when acc is null then 'NO_ACCESSION' when at_end=0 then 'NO_LOCATOR' when on_form=0 then 'FORM_DATE'
       when in_window=0 then 'DURATION' when n=0 then 'UNIT' when n>1 and n_values=1 then 'DUPLICATE_VALUE'
       when n>1 then 'MULTIPLE' when ar is null then 'EMPTY_INPUT' when ar=chosen.amount then 'AR_MATCH'
       when mr=chosen.amount then 'MR_ONLY' else 'OTHER' end as status
       from joined order by ticker,date,reportperiod,dimension,item) to ? (format parquet,compression zstd)""",[str(dest)]).fetchall()
    return n
def run(steps):
    guard(OUT,8<<30);cfg=config()
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(FREEZE,cfg);files={};total=Counter();counts=Counter();done=0
    with connect() as db:
        prepare(db,cfg)
        for a,m in zip(sorted(cfg['raw']),sorted(cfg['mapped']),strict=True):
            yr=Path(m).parent.name;folder=OUT/yr;file=folder/'三项.parquet';meta=folder/'回读.json'
            if not folder.exists():
                if done>=steps:continue
                guard(folder,5<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as temp:
                    st=Path(temp)/'stage';st.mkdir();p=st/file.name
                    n=batch(db,a,m,p)
                    rec=dict(source=key,data=sha(p),rows=n,raw=a,mapped=m,eligible=False)
                    save_new(st/meta.name,rec)
                    os.rename(st,folder)
                done+=1
            v=read(meta)
            check(v['source']==key and sha(file)==v['data'] and v['raw']==a and v['mapped']==m,'回读')
            files[str(file)]=v['data']
            rows=db.execute("select dimension,status,count(*) from read_parquet(?) group by 1,2",[str(file)]).fetchall()
            check(sum(x[2] for x in rows)==3*v['rows'],'行数')
            for dim,status,num in rows:total[dim]+=num;counts[status]+=num
            if len(files)%10==0:print(yr,len(files),sum(total.values()),flush=True)
    if len(files)==37:
        check(total=={k:3*v for k,v in cfg['denominator'].items()},'覆盖')
        summary=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),source=key,files=files,
          totals=dict(total),counts=dict(counts),eligible=False,corrected=0)
        print(save_new(REPORT,summary),counts,flush=True)
        check(read(REPORT)==summary,'汇总')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--steps',type=int,default=37)
    n=p.parse_args().steps;check(0<=n<=37,'分区')
    with external_output_lock(M/'中心.lock'):run(n)

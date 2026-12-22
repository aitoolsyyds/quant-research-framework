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
from issuer_period_roll import REPORT as ROLL,PACK,TRIAL
DEST=OUT/'实际期末与修订影响'
REPORT=DEST/'逐月可见性.json'
POLICY=dict(BASE,目标='按申报人实报期末区分季包日期差异，核对各月当时的原报和修订，查回无定位与疑似错期的备用来源。',
 范围='155999条原始输入和备选、全部660964条有效历史引用。第四季696条金额差异另按原行回查。',
 输入='两版定期申报主索引和全部候选、SEC季包、历史输入与截止时间。',
 判断规则='使用同主体、同实际期末和适用表单。按受理时刻与每个截止先后作双版本比较。未关联、多个版本、冲突、晚于或恰在截止和跨界分别保存。按申报号重新核对原报与修订的直接金额。',
 业务边界='原主体与候选主体分别检索。只作证据核查，不以当期单位或时间猜测前身，不把两种提取方式当作独立来源。无修订不证明没有其他重述。',
 输出='输入原键、逐申报及版本顺序、替代线索及金额、逐月可见状态、原第四季风险与应有键。',
 独立验收='从原包复原所有选定文件及期间，独立核对时刻与逐月修订和原报关系、缺证和多版本不自动合并。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    for doc,h,views in [(PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'b':'输入与季包'}),
       (TRIAL,'71e9a1759582a9047b36659a15c33a4b59f1d379b37fa2594553d5d1c07e3509',{'hot':'逐原行风险'}),
       (ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'m':'申报键','r':'两版时间'}),
       (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',{'u':'原行用途','t':'逐月字段'})]:
        pin(doc,h)
        for v,name in views.items():
            p=doc.parent/(name+'.parquet');pin(p,read(doc)['files'][p.name])
            db.read_parquet(str(p)).create_view(v)
    for view,kind in [('sub','filers'),('num','hits')]:
        files=sorted(p for p in read(PACK)['source'] if p.endswith('/'+kind+'.parquet'))
        check(len(files)==71,'季包')
        for f in files:pin(Path(f),read(PACK)['source'][f])
        db.read_parquet(files,filename=True).create_view(view)
    db.execute("set timezone='UTC'")
    return pins
def assess(db):
    q=db.execute
    q("""create temp table scope0 as with issuers as (
          select idx,cik company from b union select idx,company from m where role0='INPUT')
        select i.idx,i.company,b.cik,b.dimension,b.fiscalperiod,b.reportperiod,b.filed,b.currency,b.gp,b.assets,
               b.dimension='ARY' or right(b.fiscalperiod,2)='Q4' annual
        from issuers i join b using(idx)""")
    q("""create temp table possible as select s.*,r.acc,r.kind,r.earlier,r.later,r.clock0,r.filing,r.actual,
         r.kind like '%/A' amended,r.kind in ('10-K','10-K/A','10-Q','10-Q/A') domestic,
         m.idx is not null linked, s.company=s.cik current_cik,
         r.filing=s.filed same_filing, r.filing<s.filed prior_filing
         from scope0 s join r on r.company=s.company and r.actual=s.reportperiod
         left join m on m.idx=s.idx and m.adsh=r.acc and m.company=s.company and m.role0='INPUT'
         where (s.annual and r.kind in ('10-K','10-K/A','20-F','20-F/A','40-F','40-F/A'))
          or (not s.annual and r.kind in ('10-Q','10-Q/A'))""")
    q("""create temp table raw as select p.idx,p.company,p.acc,p.currency,p.dimension,s.period,s.form,s.fp,
           s.fy,s.sub_line,s.nciks,s.filed,split_part(s.filename,'/',-2) pkg
          from possible p join sub s on p.acc=s.adsh and p.company=lpad(s.cik,10,'0') and p.kind=s.form
          where not p.linked or p.amended or p.idx in (select idx from m where role0='INPUT' and kind like '%/A')""")
    q("""create temp table amounts as select x.*,n.num_line,n.tag,n.uom,n.qtrs,n.version,n.value,n.footnote,
             try_cast(n.value as decimal(38,4)) amount
           from raw x join num n on n.adsh=x.acc and split_part(n.filename,'/',-2)=x.pkg and n.ddate=x.period
           where split_part(n.version,'/',1) in ('us-gaap','ifrs') and coalesce(n.coreg,'')='' and coalesce(n.segments,'')=''
             and ((n.tag='Assets' and n.qtrs='0') or (n.tag='GrossProfit' and n.qtrs=if(x.dimension='ARY','4','1')))""")
    check(not q("""select 1 from amounts where value<>'' and
        (amount is null or not regexp_full_match(value,'-?[0-9]+([.][0-9]{1,4})?')) limit 1""").fetchall(),'数值精度')
    q("""create temp table versions as with cmp as (
         select idx,company,acc,count(distinct (pkg,sub_line)) lines,
           if(countif(tag='GrossProfit')=1,min(amount) filter(tag='GrossProfit'),null) stated_gp,
           if(countif(tag='Assets')=1,min(amount) filter(tag='Assets'),null) stated_assets,
           bool_and(nciks='1') single_issuer from amounts where currency=uom group by 1,2,3)
         select p.*,c.* exclude(idx,company,acc),c.stated_gp=try_cast(p.gp as decimal(38,4)) gp_equal,
         c.stated_assets=try_cast(p.assets as decimal(38,4)) asset_equal,false eligible
         from possible p left join cmp c using(idx,company,acc)""")
    q("""create temp table links as select m.*,v.idx is not null periodic,
          m.earlier<b.earliest and m.later<b.earliest before_first,
          m.filing=m.filed day_aligned,m.company=m.cik master_aligned,m.actual=m.reportperiod period_aligned
        from m join b using(idx) left join versions v on v.idx=m.idx and v.company=m.company and v.acc=m.acc
        where m.role0='INPUT'""")
    q("""create temp table key0 as with matched as (
       select idx,count(*) candidates0,countif(periodic) regular,countif(end_check='PACKAGE_DIFF') package_shift,
       countif(end_check='OTHER_PERIOD') other_period,countif(end_check='MISSING_END') no_period,
       countif(kind like '%/A') edits,countif(day_aligned) dated,countif(master_aligned) master_same,
       countif(period_aligned) actual_same,countif(clock0='SAME') identical
       from links group by 1), alternates as (
       select idx,count(*) periods,countif(not amended) originals,countif(amended) amendments,
           countif(not linked and not amended) other_originals,countif(not linked and amended) other_edits,
           countif(not linked and not amended and single_issuer and lines=1 and gp_equal and asset_equal) other_both
       from versions group by 1)
       select b.idx,b.security_id,b.ticker,b.reportperiod,b.filed,b.dimension,b.fiscalperiod,b.used_count,
        h.grouping0,h.same_end,h.same_day,a.* exclude(idx),z.* exclude(idx),false eligible
        from b left join matched a using(idx) left join alternates z using(idx) left join hot h using(idx)""")
    q("""create temp table refs as select u.idx,u.security_id,u.d,u.route,u.last_period,t.cutoff
         from u join t using(security_id,d,route)""")
    q("""create temp table allocation as with related as (
         select e.idx,e.d,count(*) linked_n,countif(l.earlier<e.cutoff and l.later<e.cutoff) visible,
          countif(l.earlier>=e.cutoff and l.later>=e.cutoff) late,
          countif((l.earlier<e.cutoff)<>(l.later<e.cutoff)) crossed,
          countif(l.clock0='SHIFT') moved,
          countif(l.kind like '%/A' and l.earlier<e.cutoff and l.later<e.cutoff) linked_amended
         from refs e join links l using(idx) group by 1,2), eligible_versions as (
         select e.idx,e.d,
          countif(not v.amended and v.earlier<e.cutoff and v.later<e.cutoff) original_before,
          countif(v.amended and v.earlier<e.cutoff and v.later<e.cutoff) revised_before,
          countif(v.amended and v.earlier>=e.cutoff and v.later>=e.cutoff) revised_after,
          countif((v.earlier<e.cutoff)<>(v.later<e.cutoff)) boundary0,
          countif(v.clock0 not in ('SAME','SHIFT')) unconfirmed,
          countif(not v.linked and not v.amended and v.earlier<e.cutoff and v.later<e.cutoff and v.single_issuer
             and v.lines=1 and v.asset_equal and v.gp_equal) alternate_equal
         from refs e join versions v using(idx) group by 1,2)
        select e.*,a.* exclude(idx,d),v.* exclude(idx,d),false eligible from refs e
          left join related a using(idx,d) left join eligible_versions v using(idx,d)""")
    def rows(sql):return [list(x) for x in q(sql).fetchall()]
    check(rows("select count(*),count(distinct idx),countif(grouping0 is not null),countif(eligible) from key0")==[[155999,155999,696,0]],'分母')
    check(rows("select count(*),count(distinct (idx,adsh)) from links")==[[149778,149778]],'候选')
    check(rows("select count(*),count(distinct (idx,d)),count(distinct (security_id,d)),countif(eligible) from allocation")==[[660964,660964,210700,0]],'实际引用')
    check(not q("""select idx from key0 left join (select idx,count(*) k from allocation group by idx) using(idx)
        where coalesce(k,0)<>used_count""").fetchall(),'历史观察')
    check(not q("select 1 from versions group by idx,company,acc having count(*)<>1").fetchall(),'重复申报')
    return dict(keys=rows("""select count(*),countif(candidates0 is null),countif(candidates0 is null and periods>0),
        countif(actual_same>0),countif(package_shift>0),countif(other_period>0),countif(edits>0),
        countif(edits>0 and other_originals>0),countif(edits>0 and other_both>0) from key0""")[0],
        trace=rows("""select count(*),countif(linked_n is null),countif(late>0),countif(crossed>0),
          countif(moved>0),countif(revised_before>0),countif(revised_after>0),countif(linked_amended>0),
          countif(linked_amended>0 and original_before>0),countif(alternate_equal>0) from allocation""")[0],
        fourth=rows("""select grouping0,count(*),countif(actual_same>0),countif(package_shift>0),
          countif(edits>0),countif(other_both>0) from key0 where grouping0 is not null group by 1 order by 1"""),
        versions=rows("""select count(*),countif(amended),countif(not linked),countif(eligible) from versions""")[0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原行范围','key0','idx'),('已关联','links','idx,adsh'),('原报及修订','versions','idx,company,acc'),('逐月版本','allocation','idx,d'),('季度定位','raw','idx,company,acc,pkg,sub_line'),('季度金额','amounts','idx,company,acc,pkg,sub_line,num_line')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

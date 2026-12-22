from issuer_spells import (M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,prepare,INDEX,FILES,REPORT as FIRST,POLICY as BASE)
from insider_index import ROOT
from zipfile import ZipFile
import csv,io,json
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from issuer_spells_replay import REPORT as REPLAY
from research_gp_issuer import REPORT as GP
from form13_times import verify_package
from sec_snapshot import PACKAGE,RECEIPT
from collections import defaultdict
DEST=OUT/'两版申报到达对照'
REPORT=DEST/'历史主体与财报.json'
POLICY=dict(BASE,目标='将同日代码疑点与财报候选、原观察及两版 SEC 受理档案按主键对照，限制事后回填。',
 范围='全部历史主体疑点申报和毛利资产跨主体任务，不遗漏缺少对应主体的行。原观察日与截止日分开核查。',
 输入='SEC 两版 submissions.zip、83个季度原件独立复核、身份观察点和财报主体候选。',
 输出='原始受理号双版本与缺口，逐观察的两版时刻比较，财报逐原行的期间及主体线索。',
 判断规则='按申报主体和申报号取原始受理时间。同一报告期内、早于财报申报日、同一证券区间、非修订和可消歧的发行人代码才列为期间支持。两版时刻分别比较，不以较早版本自动放行。',
 业务边界='SEC 同源材料用于核查申报主体线索。两版均早于截止也不能证明供应商到达、法律或会计连续性。新旧冲突独立保留。',
 独立验收='两版原包主件与历史子件逐件读回。按日历和时区分别检验两边的归属、期间、文件类型及先后，按永久号独立复核重数与缺口。',
 完成条件='所有争议申报、关联观察及旧财报主体任务有唯一位置和明确分类。时点冲突和缺证原样保留。')
def init(db):
    pins=prepare(db)
    db.execute("set timezone='UTC'")
    for p,h,tables in [(REPLAY,'a05a278d6897003e5ca909a1ac13dada1450d5bfc795053b6d10e3e780643fa6',{'hot':'历史主体原行','issues':'观察位置'}),
      (GP,'bf145828bdb73c7590cfe767f829561d65fe154622aeb7b686f493c8cb2fd9aa',{'g':'身份核查','lk':'申报候选'})]:
        check(sha(p)==h,'前序证据');pins[str(p)]=h;doc=read(p)
        for k,v in tables.items():
            f=p.parent/(v+'.parquet');check(sha(f)==doc['files'][f.name],'表漂移')
            pins[str(f)]=sha(f);db.read_parquet(str(f)).create_view(k)
    old=verify_package()
    check(old['digest']=='ea44648ff0614a20e4cafb9d82b1db265a1e609f1c3b06f590e230d3e44db0cd'
       and sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0'
       and sha(PACKAGE)==read(RECEIPT)['digest'],'原包')
    pins[old['path']]=old['digest'];pins[str(PACKAGE)]=sha(PACKAGE);pins[str(RECEIPT)]=sha(RECEIPT)
    db.execute("""create temp table wanted as select issuer,acc,kind,dt,'345' family from hot
       union select issuer,adsh,form,strptime(sub_day,'%Y%m%d')::date::varchar,'FIN' from lk""")
    ids=defaultdict(set)
    for issuer,acc in db.sql('select issuer,acc from wanted').fetchall():ids[issuer].add(acc)
    check(sum(map(len,ids.values()))==db.sql('select count(*) from wanted').fetchall()[0][0]==87507,'申报号')
    db.execute('create temp table records(batch varchar,issuer varchar,acc varchar,member_name varchar,ordinal0 int,form0 varchar,filed varchar,stamp varchar,period0 varchar)')
    db.execute('create temp table gaps(batch varchar,issuer varchar,member_name varchar)')
    with TemporaryDirectory(dir=OUT) as tmp:
        for label,path in [('earlier',Path(old['path'])),('later',PACKAGE)]:
            out=Path(tmp)/'batch.csv';absent=[]
            with ZipFile(path) as z,out.open('w',newline='') as f:
                writer=csv.writer(f)
                for issuer,need in sorted(ids.items()):
                    name='CIK'+issuer+'.json'
                    if name not in z.NameToInfo:
                        absent.append((label,issuer,name));continue
                    obj=json.loads(z.read(name))
                    check(int(obj['cik'])==int(issuer),'原件主体')
                    for member in [name]+[x['name'] for x in obj['filings']['files']]:
                        check(member.startswith('CIK'+issuer),'成员归属')
                        if member not in z.NameToInfo:
                            absent.append((label,issuer,member));continue
                        sub=obj['filings']['recent'] if member==name else json.loads(z.read(member))
                        for j,key in enumerate(sub['accessionNumber']):
                            if key in need:writer.writerow((label,issuer,key,member,j,*[sub[x][j] for x in ['form','filingDate','acceptanceDateTime','reportDate']]))
            if absent:db.executemany('insert into gaps values (?,?,?)',absent)
            db.execute("""insert into records select * from read_csv(?,header=false,delim=',',all_varchar=true)""",[str(out)])
            print(label,len(absent),flush=True)
    for f,view,h in [(FILES/'periods.parquet','periods0',read(FIRST)['source'][str(FILES/'periods.parquet')]),
         (FIRST.parent/'证券申报日.parquet','control0',read(FIRST)['files']['证券申报日.parquet'])]:
        check(sha(f)==h,'身份凭证');pins[str(f)]=h;db.read_parquet(str(f)).create_view(view)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table gathered as select batch,issuer,acc,count(*) n,min(form0) form0,min(filed) filed,
         min(stamp) stamp,min(period0) period0 from records group by 1,2,3""")
    q("""create temp table timeline as with t as (select w.*,e.n earlier_n,l.n later_n,e.stamp old_time,l.stamp new_time,
          e.period0 old_period,l.period0 new_period,e.form0 old_form,l.form0 new_form,e.filed old_day,l.filed new_day,
          if(regexp_matches(e.stamp,'(Z|[+-][0-9]{2}:[0-9]{2})$'),try_cast(e.stamp as timestamptz),null) old_ts,
          if(regexp_matches(l.stamp,'(Z|[+-][0-9]{2}:[0-9]{2})$'),try_cast(l.stamp as timestamptz),null) new_ts
          from wanted w left join gathered e on e.batch='earlier' and w.issuer=e.issuer and w.acc=e.acc
          left join gathered l on l.batch='later' and w.issuer=l.issuer and w.acc=l.acc)
       select *,case when earlier_n is null or later_n is null then 'MISSING'
           when earlier_n<>1 or later_n<>1 then 'DUPLICATE'
           when old_day is distinct from dt or new_day is distinct from dt or old_form is distinct from kind or new_form is distinct from kind then 'HEADER'
           when old_ts is null or new_ts is null then 'UNZONED'
           when old_ts<>new_ts then 'SHIFT' else 'AGREE' end clock_state,false eligible from t""")
    q("""create temp table obs as with joined as (
         select i.id,i.d,i.monthly,i.phase,i.dt,i.finding,h.issuer,h.master_cik,h.acc,h.orig,b.cutoff_utc,
          t.clock_state,t.old_ts,t.new_ts,cast(b.cutoff_utc as timestamptz) cut
         from issues i join hot h on i.id=h.id and i.lo=h.lo and i.dt=h.dt
         join panel b on b.id=i.id and b.d=i.d and b.monthly=i.monthly
         join timeline t on t.acc=h.acc and t.issuer=h.issuer where i.finding in ('DIFFERENT','MIXED'))
       select *,case when not orig then 'AMENDMENT' when clock_state not in ('SHIFT','AGREE') then clock_state
           when old_ts<=cut and new_ts<=cut then 'BOTH_BEFORE'
           when old_ts>cut and new_ts>cut then 'BOTH_AFTER' else 'STRADDLE' end position0,false eligible from joined""")
    q("""create temp table signal as select id,d,monthly,phase,dt,finding,
         countif(orig and issuer<>master_cik) differing,
         countif(orig and issuer<>master_cik and position0='BOTH_BEFORE') prior_both,
         countif(orig and issuer<>master_cik and position0='BOTH_BEFORE' and clock_state='AGREE') prior_agree,
         countif(orig and issuer<>master_cik and position0='STRADDLE') straddles,
         countif(orig and issuer<>master_cik and position0='BOTH_AFTER') late,
         countif(orig and issuer<>master_cik and position0 not in ('BOTH_BEFORE','STRADDLE','BOTH_AFTER')) unknown_clock,
         false eligible from obs group by 1,2,3,4,5,6""")
    q("""create temp table base0 as select lk.idx,lk.adsh,lk.issuer,lk.filed,lk.reportperiod,g.security_id,lk.other_id,lk.exact_dates,
         lk.before_use,lk.gp_check,lk.first_used,t.clock_state,t.old_ts,t.new_ts,t.old_period,t.new_period,lk.joint,
         lk.first_used>=t.old_ts and lk.first_used>=t.new_ts and t.clock_state in ('SHIFT','AGREE') and
            t.old_period=lk.reportperiod and t.new_period=lk.reportperiod fiscal_before
       from lk join g using(idx) join timeline t on t.issuer=lk.issuer and t.acc=lk.adsh""")
    q("""create temp table evidence as select x.idx,x.adsh,x.issuer,h.acc,h.dt,h.company,h.sym,h.lo,
          y.clock_state,y.old_ts,y.new_ts,
          y.clock_state in ('SHIFT','AGREE') and y.old_ts<x.old_ts and y.old_ts<x.new_ts
            and y.new_ts<x.old_ts and y.new_ts<x.new_ts earlier
        from base0 x join hot h on x.security_id='SHARADAR:'||h.id and x.issuer=h.issuer
        join timeline y on y.issuer=h.issuer and y.acc=h.acc
        join periods0 p on x.security_id=p.security_id and h.lo=p.valid_from
        join control0 a on h.id=a.id and h.dt=a.dt
        where x.other_id and x.exact_dates and x.before_use and h.orig and h.issuer<>h.master_cik
          and a.finding='DIFFERENT' and h.dt>=x.reportperiod and h.dt<x.filed
          and x.reportperiod>=p.valid_from and x.filed<p.valid_to and p.symbol_gap='0' and p.issue=''""")
    q("""create temp table resolved as with aux as (
         select idx,adsh,issuer,count(*) n,countif(earlier) prior_n,countif(earlier and clock_state='AGREE') stable_n
         from evidence group by all), links as (
         select b.idx,countif(other_id and exact_dates and before_use) nref,countif(fiscal_before and other_id and exact_dates and before_use) aligned,
         countif(fiscal_before and prior_n>0) matched,countif(fiscal_before and stable_n>0 and b.clock_state='AGREE') stable,
         countif(fiscal_before and prior_n>0 and not joint and gp_check='EQUAL') direct from base0 b left join aux using(idx,adsh,issuer) group by b.idx)
       select g.idx,g.security_id,g.ticker,g.category,g.used_count::int uses,g.cik,g.filed,g.reportperiod,
         nref,aligned,matched,stable,direct,false eligible from g left join links using(idx)""")
    def rows(sql):return [list(a) for a in q(sql).fetchall()]
    check(rows('select count(*),count(distinct acc) from timeline')==[[87507,87507]],'时钟分母')
    check(rows('select count(*),count(distinct (id,d,monthly,phase)),countif(differing<>prior_both+straddles+late+unknown_clock or differing=0) from signal')==[[8364,8364,0]],'旧观察')
    check(rows('select count(*),count(distinct idx),countif(eligible) from resolved')==[[2161,2161,0]] and
        rows('select count(*) from base0')==[[2042]],'财报范围')
    return dict(clock=rows("select family,clock_state,count(*) from timeline group by 1,2 order by 1,2"),
        observed=rows("""select phase,monthly,count(*),countif(prior_both>0),countif(prior_agree>0),countif(straddles>0),
          countif(late=differing),countif(unknown_clock>0) from signal group by 1,2 order by 1,2"""),
        gp=rows("""select count(*),countif(aligned>0),countif(matched>0),countif(stable>0),countif(direct>0),
            count(distinct security_id) filter(matched>0),sum(uses) filter(matched>0) from resolved where nref>0""")[0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('两版原索引','records','issuer,acc,batch,member_name,ordinal0'),('缺件','gaps','batch,issuer,member_name'),('时钟','timeline','issuer,acc'),('原观察对照','obs','id,d,monthly,phase,acc'),('时点分类','signal','id,d,monthly,phase'),('原报对照','base0','idx,issuer,adsh'),('期间线索','evidence','idx,issuer,adsh,acc'),('原行归类','resolved','idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

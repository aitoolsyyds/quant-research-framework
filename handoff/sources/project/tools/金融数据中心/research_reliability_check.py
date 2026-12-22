"""Independently reconstruct relevant notices, compare original pilot field holds, and isolate historic report conflicts."""
from datetime import datetime
from bisect import bisect_right
from collections import Counter,defaultdict
import csv,gzip
from research_reliability import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,CAL,RAW,REPORT as RISK,DEST as R,inputs,persist,POLICY as BASE)
from pilot_gp_refs import REPORT as OLD,OUT as P,C,BR
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'两套输入独立对照'
REPORT=DEST/'试点状态差异.json'
POLICY=dict(BASE,目标='对照原试点与批次的通知范围、同月多报告和缺失原因。按原行号独立构建全量通知命中，避免过度隔离。',
 范围='两套时钟重叠的23200键，重点是较早有值而较晚无值的125键、两边均无值状态不同的3键。全132个月复核可能受同类问题影响的旧记录。',
 输入='旧试点引用回执、主报告版本、原始提示CSV、月末试算状态与引用、交易日历、申报匹配证据。',
 判断规则='仅对原试点实际被搁置的字段追溯引用和通知原文位置。早晚时点分开复核，实际依赖与只在备选时影响选择的关系分别标明。完整目录冲突比较原4至32个月定义及实际引用。',
 独立验收='逐报告日历日期索引、通知逐行、原始引用及月末程序的SQL和Python两套推导。试点为不同实现，时钟不同的例外必须保留。',
 业务边界='报告日期冲突保留，不能向前或向后套用。季度窗口序号用于定位，不计算比率。通知正文和实际首次公开未核实者不得提高质量。',
 完成条件='全量原始键与通知回查、每一个差异有范围和原因、不裁定未证实金额或补入无值。')
def dt(t):
    v=datetime.fromisoformat(t)
    check(v.utcoffset() is not None,'时区')
    return v
def setup(db):
    refs={}
    for doc,h in [(RISK,'959506f0922ebb32719884f87e42a6b553f3461e6e9a1d87909964168a05dd9c'),
        (OLD,'edc31971201c3bc6f6f6f084911b0b29b6b3729421be056ba5ee517d36236e16')]:
        check(sha(doc)==h,'上游摘要')
        refs[str(doc)]=h;refs.update(read(doc)['source'])
        for name,digest in read(doc).get('files',{}).items():refs[str(doc.parent/name)]=digest
    pilot={}
    for m,h in read(OLD)['parts'].items():
        receipt=P/m/'引用回执.json';data=P/m/'引用.json'
        refs[str(receipt)]=h;refs[str(data)]=read(receipt)['output']
        for row in read(data):
            k=tuple(row[:2]);check(k not in pilot and k[1].replace('-','')[:6]==m,'试点原行重复')
            pilot[k]=row
    check(len(pilot)==23200 and all(sha(Path(p))==h for p,h in refs.items()),'证据完整')
    paths,facts,_=inputs()
    for name,path in [('trial',paths),('facts',facts),('bridge',str(C/'时钟隔离.parquet')),
        ('audit',str(R/'逐月排查.parquet')),('hits',str(R/'实际依赖.parquet'))]:
        db.read_parquet(path,hive_partitioning=False).create_view(name)
    return refs,pilot
def replay(db):
    q=db.execute
    sids={k for k, in q('select distinct security_id from trial').fetchall()}
    with gzip.open(CAL,'rt') as f:cal={k['session_date']:dt(k['close']) for k in csv.DictReader(f)}
    days=sorted(cal);notices={};byid=defaultdict(list)
    with RAW.open(encoding='utf-8-sig') as f:
        for line,r in enumerate(csv.DictReader(f),2):
            sid='SHARADAR:'+r['permaticker']
            if sid not in sids:continue
            filing=r['filing_date'];time=cal[days[bisect_right(days,filing)]]
            notices[line]=(sid,filing,time);byid[sid].append((line,filing,time))
    check(len(notices)==2263,'CSV分母')
    facts={idx:(sid,dim,day,end) for idx,sid,dim,day,end in q("""select ordinal,security_id,dimension,date,reportperiod
      from facts semi join (select distinct security_id from trial where notice_review) using(security_id)""").fetchall()}
    actual=set(q('select security_id,d,dim,idx,notice_line from hits').fetchall())
    expected=set();links=defaultdict(set);n=0
    cur=q("""select security_id,observation_date,cutoff_utc,numerical_state,notice_review,required,annual_ordinals,
           quarter_ordinals from trial""")
    while batch:=cur.fetchmany(25000):
        for sid,d,cut,state,warn,required,yr,qr in batch:
            cut=dt(cut);seen=[(i,t) for i,t,stamp in byid.get(sid,()) if stamp<=cut]
            check(bool(seen)==warn,'通知时钟');n+=1
            if not warn or state!='FINITE':continue
            for dim in required:
                for idx in (yr if dim=='ARY' else qr):
                    owner,kind,day,end=facts[idx]
                    check(owner==sid and dim==kind,'报告引用')
                    for line,filing in seen:
                        if day<filing:
                            expected.add((sid,d,dim,idx,line))
                            links[sid,d].add((dim,idx,line))
    check(n==346942 and actual==expected and len(expected)==11796,'原行与SQL不一致')
    return notices,facts,links
def compare(db,pilot,notices,facts,links):
    q=db.execute
    q("""create temp table conflicts as with periods as (
       select security_id,dimension,reportperiod,min(modeled_utc::timestamptz) visible
       from facts group by 1,2,3)
       select x.security_id,x.dimension,x.reportperiod earlier,y.reportperiod later,
         greatest(x.visible,y.visible) both_visible from periods x join periods y using(security_id,dimension)
       where left(x.reportperiod,7)=left(y.reportperiod,7) and x.reportperiod<y.reportperiod""")
    q("""create temp table exposure as select security_id,observation_date d,numerical_state,dimension,earlier,later,
       both_visible,date_diff('month',earlier::date,observation_date::date) age,
       list_contains(required,dimension) required_branch from conflicts join trial using(security_id)
       where both_visible<=cutoff_utc::timestamptz""")
    axes={(a,b):(dim,e,l,age) for a,b,dim,e,l,age in q('select security_id,d,dimension,earlier,later,age from exposure').fetchall()}
    q("""create temp table overlap as select b.*,t.notice_review,t.route,t.required,t.annual_ordinals,t.quarter_ordinals,
        t.quarter_anchor,t.reportperiod,t.reason,t.numerical_state from bridge b join trial t
         on b.security_id=t.security_id and b.d=t.observation_date and b.frozen_utc=t.cutoff_utc""")
    rows=[];marks=[];allholds=Counter()
    for a,d,g,r,c,t,comp,route in q('select security_id,d,gp_state,gp_reason,pilot_utc,frozen_utc,comparison,route from overlap').fetchall():
        sid,day,origin,cut,state,reason,req,deps=pilot[a,d]
        check((g,r,c)==(state,reason,cut),'试点状态')
        link=links.get((a,d),set());pairs=set();same=set()
        for dim,end,field,kind,code,locations,vers,member in deps:
            if kind!='DEPENDENT_NONRELIANCE_SCOPE_REVIEW':continue
            check(code=='HELD_UNKNOWN' and locations and vers,'原通知位置')
            for v in locations:
                line=int(v.removeprefix('D55:NOTICE:'))
                owner,filing,stamp=notices[line]
                check(owner==a and stamp<=dt(c),'原通知身份及截止')
                for idx,filed in vers:
                    check(facts[idx]==(a,dim,filed,end) and filed<filing,'通知引用一致性')
                    key=(dim,idx,line);pairs.add(key)
                    if key in link:same.add(key)
                    marks.append([a,d,origin,dim,end,field,idx,filed,line,filing,stamp.isoformat(),key in link])
        if pairs:allholds[comp]+=1
        if comp not in ('ONLY_BATCH_VALUE','OTHER_DIFFERENCE'):continue
        if r.startswith('HELD_UNKNOWN'):
            check(pairs,'缺原通知')
            if same:
                tag='DIRECT_NOTICE' if any(dim==route for dim,idx,line in same) else 'REQUIRED_ALTERNATIVE_NOTICE'
            elif all(notices[line][2]>dt(t) for dim,idx,line in pairs):tag='NOTICE_BETWEEN_CUTOFFS'
            else:tag='DIFFERENT_DEPENDENCY'
        elif r.startswith('CONFLICT_MULTIPLE_NATIVE'):
            check((a,d) in axes and not deps,'多报冲突')
            tag='OUTSIDE_WINDOW' if not 4<=axes[a,d][3]<=32 else 'WITHIN_WINDOW'
        elif r=='SOURCE_MISSING_RAW_ROLE:revenue:raw':
            check(any(x[2]=='revenue' and x[4]=='SOURCE_MISSING' for x in deps),'缺收入')
            tag='ANCHOR_THEN_MISSING'
        else:
            check(r=='NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:NO_ACTIVE_DECLARED_REPORT' and not deps,'额外原因')
            tag='CATALOG_UNKNOWN'
        rows.append((a,d,origin,tag,len(pairs),len(same)))
    check(len(rows)==128 and q('select count(*) from overlap').fetchall()==[(23200,)],'全状态范围')
    q("""create temp table decisions as select unnest(?) security_id,unnest(?) d,unnest(?) raw_line,
          unnest(?) tag,unnest(?) pilot_pairs,unnest(?) common_pairs""",[list(x) for x in zip(*rows)])
    q("""create temp table result as select a.*,b.* exclude(security_id,d),x.dimension axis_dim,x.earlier,x.later,x.age,
        false eligible from decisions a join overlap b using(security_id,d) left join exposure x using(security_id,d)""")
    check(q("""select count(*),countif(tag='ANCHOR_THEN_MISSING' and
        (quarter_anchor::timestamptz is distinct from pilot_utc::timestamptz or reason!='MODEL_ANCHOR_AFTER_CUTOFF')),
        countif(tag='CATALOG_UNKNOWN' and reason!='NO_ACTIVE_DECLARED_REPORT') from result""").fetchall()==[(128,0,0)],'缺数复核')
    stats=[list(x) for x in q("""select tag,count(*),count(distinct security_id),sum(pilot_pairs),sum(common_pairs)
         from result group by 1 order by 1""").fetchall()]
    axes_counts=[list(x) for x in q("""select numerical_state,age between 4 and 32,count(*),
         count(distinct security_id) from exposure group by 1,2 order by 1,2""").fetchall()]
    return stats,axes_counts,dict(allholds),sorted(marks)
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs,pilot=setup(db)
        stats,axes,holds,marks=compare(db,pilot,*replay(db))
        files=persist(db,Path(tmp),[('差异追溯','result','security_id,d'),('多报范围','exposure','security_id,d,earlier,later')])
        files['原通知引用.json']=save_new(Path(tmp)/'原通知引用.json',marks)
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
          policy=POLICY,files=files,stats=stats,axes=axes,holds=holds,
          columns=['security_id','d','raw_line','dimension','reportperiod','field','ordinal','filed','notice_line','notice_date','model_clock','same_pair'],
          eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'复核回读')
        print(REPORT,sha(REPORT),stats,axes,holds)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()

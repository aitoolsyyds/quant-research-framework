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
from research_unit_reports import inputs
from research_unit_reports_check import REPORT as GAP
from sec_label_union import FIX
from research_unknown_axis import REPORT as UN,MATRIX,numeric
from research_separation_filings import ROOT,lookup,CAL,csv,gzip,sources,EV as EVREP,REPORT as FIL
import struct
DEST=OUT/'分离交易历史资格'
REPORT=DEST/'交易类别与资格时钟.json'
DOCS=[["1620179/000121390015002648/f10k2014_quinparioacqui.htm","10243fd328141cd0243d4519268646343f4682e863694db825a8a153490cb650"],["1620179/000121390016011905/f10k2015_quinparioacq.htm","a1c1aa4b7ae95d8557138fd3add4cb4d24067fd3ea1c58891fbace28d3c7b15b"],["1620179/000121390017001994/f10k2016_quinparioacq.htm","156c45ad20a6e727d3e6245c701eea176a5e3a2026c79700147d015ef71cff7c"],["1620179/000104746918001782/a2234859z10-k.htm","289d2b669d786271cf7d1a238bb672d48432fc32833f3e63a70795631f223257"],["1620179/000110465917045583/a17-18052_18k.htm","66142a747a2959e4214d1c87db8136bbb234d8065025c1b2fba17e36756ee2aa"],["1846253/000110465921119820/tm2128432d1_8k.htm","7c9a4e710bbf5f954ae7c644257b71b67e17d28c0479d34369808fe5bcd89c32"],["1846253/000110465922038205/ahpa-20210630x10k.htm","5e03081b183336854a31b0b4a150b8a9104c6593f664313a28597d471faaa65d"]]
POLICY=dict(BASE,目标='核实所有在拆分转换前进入旧池的观察，并将未入池的拆分日期风险与已有资格调查逐键合并。',
 范围='固定历史2015至2025，全部可定位前段的拆分、六家首日、此前疑点、原资格限制和新增原件。',
 输入='D007、SEC原件及受理索引、历史入池、原资格矩阵、交易日历、前期核查并集。',
 判断规则='交易资格随决策时点核对，拆分前入池不自动解释为错误。交易所普通股开始交易、公告可见、原始数据实际到达分开。未知区间不推断。',
 业务边界='不把事后确认作为当时证据，保留旧状态与反例，不替换报价，不自动拼接会计主体。',
 容差='交易日、标识、旧资格原因精确。日频下一交易日决定，月末当日决定。',
 输出='七件申报依据、既有及新增限制键、资格原状态与证据可见性。',
 核验依据='接收时间、逐件哈希和原文偏移，C136原始原因，月末和入池记录。',
 独立验收='逐年直接解码原日频矩阵，按同一决策日核对全部目标键并检查入池、未入池及未知数量。')
def init(db):
    pins=inputs(db);q=db.execute
    sources(db,pins,[
        (EVREP,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',[('全期拆分','evs'),('资格时钟','ux')]),
        (FIL,'e6945400d48df08c34d364d574160b4f6e3b5bdaa307ce8fe4ac5f39f2f2a4d3',[('双时间','clocks'),('观察时点','miss')]),
        (GAP,'5b55e8a6ddfc9a2758a03782b37c5dcb6b5f873b657b2c2e93a19d34ac0ee0ec',[('观察缺口并集','g')]),
        (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','adj')]),
        (UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('未知状态','unknown0')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    pin(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:days=[(x['session_date'],x['close']) for x in csv.DictReader(f)]
    q("create temp table dates as select unnest(?) dt,unnest(?) end0",[list(c) for c in zip(*days)])
    pin(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    pin(PACKAGE,read(RECEIPT)['digest'])
    refs=['Units, common stock and warrants are listed on the Nasdaq Capital Market',
        'common stock and warrants commenced public trading on March 9, 2015']+['common stock and warrants commenced public trading on March 9, 2015',
        'From March 9, 2015 until the July 12, 2017 closing of the Business Combination',
        'On July 12, 2017, Exela Technologies, Inc. (formerly known as Quinpario',
        'comprising the Units commencing on September 30, 2021','comprising the Units commencing September 30, 2021']
    q('create temp table proof(seq int,rel varchar,digest varchar,form0 varchar,filed varchar,accepted varchar,pos int,excerpt varchar)')
    with ZipFile(PACKAGE) as z:
        docs={x[3]:x for c in (1620179,1846253) for x in lookup(z,c)}
        for j,(r,h) in enumerate(DOCS):
            p=pin(ROOT/r,h);f=p.with_suffix('.htm.json');m=read(pin(f,sha(f)))
            filed,form,_,_,stamp=docs[r]
            check(m['sha256']==h and m['url']=='https://www.sec.gov/Archives/edgar/data/'+r and form==('8-K' if j in (4,5) else '10-K'),r)
            t=clean(p.read_text());k=t.lower().find(refs[j].lower())
            check(k>=0 and all(x.lower() in t.lower() for x in (
                ['Quinpario Acquisition Corp. 2','Nasdaq'] if j==0 else ['QPACU','QPAC','Nasdaq'] if j<3 else ['common equity of Quinpario was traded on the Nasdaq under the symbol "QPAC',
                'Our Common Stock began trading on the Nasdaq under the symbol "XELA" on July 13, 2017'] if j==3 else
                ['Exela Technologies'] if j==4 else ['AHPAU','AHPA','Nasdaq'])),str(j))
            q('insert into proof values (?,?,?,?,?,?,?,?)',[j,r,h,form,filed,stamp,k,t[max(0,k-220):k+300]])
    q("""create temp table overlapping as select p.id,p.d,p.monthly,p.asof_day,e.unit0,e.event_line
        from panel p join evs e on p.id=e.id::int and p.asof_day>=e.lo and p.asof_day<e.start0""")
    check(q('select id,count(*),count(distinct(d,monthly)) from overlapping group by 1 order by 1').fetchall()==[(171049,606,606),(635949,37,37)],'前段覆盖')
    check(q("""select count(*) from evs where (id=171049 and cik::bigint=1620179 and share0='QPAC' and start0='2017-07-13')
        or (id=635949 and cik::bigint=1846253 and unit0='AHPAU' and start0='2021-09-30')""").fetchall()==[(2,)],'身份')
    q("""create temp table focus as with keys0 as (
        select id::int id,d,monthly,asof_day,'orig' k from g union all
        select id,d,monthly,asof_day,'prior' from overlapping union all
        select id,d,monthly,asof_day,'miss' from miss where overlap0 union all
        select 171049,lag0,false,dt,'qp' from (select dt,lag(dt) over(order by dt) lag0 from dates)
        where dt between '2015-03-09' and '2017-07-14'
        union all select 171049,dt,true,dt,'qp' from
        (select max(dt) dt from dates group by left(dt,7)) where dt between '2015-03-09' and '2017-07-14')
        select id,d,monthly,asof_day,bool_or(k='orig') prior_gap,bool_or(k='prior') in_unit,
        bool_or(k='miss') on_or_after,bool_or(k='qp') sec_history from keys0 group by all""")
    plan=read(pin(MATRIX/'依据.json','2a610d54b3d0cbad97c7ef32c71d60fb01f55d2950a7e46687f735332945242c'))
    needed={}
    for i,e in q('select distinct id,asof_day from focus').fetchall():needed.setdefault(e,set()).add(i)
    q('create temp table direct(id int,asof_day varchar,obs_day varchar,raw_state int,reason0 varchar)')
    w=21052
    for y,files in sorted(plan['matrix'].items()):
        for key in ('array','index'):
            item=files[key];pin(Path(item['path']),item['sha256'])
        ix=read(Path(files['index']['path']));n=len(ix['appointments'])
        with ZipFile(files['array']['path']) as z:
            ids=struct.unpack('<'+str(w)+'q',numeric(z,'native','<i8',(w,),w*8))
            st=bytes(numeric(z,'state','|u1',(n,w),n*w));rs=bytes(numeric(z,'reason','|u1',(n,w),n*w))
        idx={v:k for k,v in enumerate(ids)}
        for j,a in enumerate(ix['appointments']):
            e=a['decision_session'];d=a['observation_session']
            if e not in needed:continue
            names={v:k for k,v in ix['reason_codes_by_decision_date'][e].items()}
            for i in needed[e]:
                k=j*w+idx[i];why=names[rs[k]]
                check(st[k]==(2 if why.startswith('UNKNOWN_') else int(why=='ELIGIBLE_VENDOR_RECONSTRUCTION')),'状态')
                q('insert into direct values (?,?,?,?,?)',[i,e,d,st[k],why])
    return pins

def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table review0 as select *,coalesce(confirmed::timestamptz<cutoff0,false) seen,coalesce(notice0::timestamptz<cutoff0,false) notice_seen from (select f.*,r.raw_state,r.reason0,r.obs_day,p.id is not null old_selected,
        u.id is not null old_unknown,a.restriction,a.issue,i.sym vendor_symbol,
        case when f.sec_history and f.asof_day<'2017-07-13' then 'QPAC' when f.sec_history then 'XELA'
          when f.id=635949 then 'AHPA' else m.historical end share_hint,
        case when f.sec_history then 'SEC_RETROSPECTIVE' when f.id=635949 then 'PRE_PLANNED_DATE'
          when f.on_or_after then 'SEPARATE_TRADING_REVIEW' else 'PRIOR_GAP' end class_basis,
        case when f.sec_history and f.asof_day<'2017-07-13' then (select accepted from proof where seq=1)
             when f.sec_history then (select accepted from proof where seq=3)
             when f.id=635949 then null else m.confirmed_at end confirmed,
        case when f.id=635949 then (select accepted from proof where seq=5) else m.notice_at end notice0,
        (t.end0::timestamptz+interval 1 second) cutoff0,null::varchar vendor_arrival,false eligible
        from focus f join direct r using(id,asof_day) join dates t on t.dt=f.asof_day
        left join panel p on (f.id,f.d,f.monthly,f.asof_day)=(p.id,p.d,p.monthly,p.asof_day)
        left join unknown0 u on (f.id,f.d,f.monthly,f.asof_day)=(u.id,u.d,u.monthly,u.asof_day)
        left join adj a on (f.id,f.d,f.monthly)=(a.id,a.observation,a.clock='month')
        left join intervals i on f.id=i.id and f.asof_day>=i.lo and f.asof_day<i.hi
        left join miss m on (f.id,f.d,f.monthly)=(m.id,m.d,m.monthly) and m.overlap0)""")
    check(facts('select count(*)=count(distinct(id,d,monthly)) and count(*)=(select count(*) from focus) and countif(old_selected<>(raw_state=1) or old_unknown<>(raw_state=2) or d<>if(monthly,asof_day,obs_day))=0 from review0')==[[True]],'原始资格')
    check(facts("""select countif(prior_gap),countif(on_or_after),countif(on_or_after and not prior_gap),countif(in_unit),
        countif(sec_history),countif(sec_history and not old_selected),countif(on_or_after and old_selected),
        countif(on_or_after and notice_seen),countif(on_or_after and seen) from review0""")==[[305,74,64,643,622,14,0,5,0]],'范围')
    return dict(n=facts('select count(*),countif(monthly),count(distinct id),countif(restriction is not null) from review0'),
        old=facts('select class_basis,raw_state,count(*),countif(monthly),countif(seen),countif(notice_seen) from review0 group by all order by 1,2'),
        qp=facts("select vendor_symbol,share_hint,reason0,count(*),countif(seen) from review0 where sec_history group by all order by 1,2,3"),
        outside=facts("select count(*),countif(lo is null) from evs"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('申报证据','proof','seq'),('资格重查','review0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

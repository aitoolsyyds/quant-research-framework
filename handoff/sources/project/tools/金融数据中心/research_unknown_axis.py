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
from research_unit_reports_check import REPORT as CHECK,FOUND,CAL,csv,gzip,sources,inputs
from key_clock_alignment import OUT as MATRIX,numeric
import struct
DEST=OUT/'原资格未知全分母'
REPORT=DEST/'日频月末未知及组合单位核对.json'
POLICY=dict(BASE,目标='核对原股票池分母，将未知、已排除与程序遗漏分开，按当时证券区间而非现时标签重建调查范围。',
 范围='2015至2025共132个月末、2766个日频观察、原21052个编号；另核前批305个调查键及850段交易代码变化。',
 输入='全月末资格、C136年度矩阵、旧入池观察、原交易时钟、历史证券区间、提前报送和调查清单。',
 判断规则='以决策日对照独立日频和月末材料，逐一核原状态和原因。仅按原日历对应日取未知状态。保留无编号、无匹配及冲突，不把没有选入解释成少下载行情。',
 业务边界='当前主档交易所和类别仅为追查线索；按时点和证据另核历史类别，不自动剔除或放行。预热与标签独立检查。',
 容差='身份、日期、状态、原因、原入池范围精确核对。日频以观察日后一个交易日为判定，月末当日判定。',
 输出='全量未知逐键表、原因表、逐时钟统计、原疑点回查及每个历史区间的未知分母。',
 独立验收='用两套原始表独立比较全部月末与相同决策日；另与全部原入池观察核对，无未解释丢失。')
def init(db):
    pins=inputs(db);q=db.execute
    sources(db,pins,[(CHECK,'5b55e8a6ddfc9a2758a03782b37c5dcb6b5f873b657b2c2e93a19d34ac0ee0ec',[('观察缺口并集','g')]),
        (FOUND,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','b')])])
    def bind(p,h):
        pins[str(p)]=sha(p);check(h==pins[str(p)],p.name);return p
    index=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    bind(index,'d9725d41187cdb734621dcb000046b8208dae6f3716a7861c7d132794209676d')
    roster=bind(Path(read(index)['roster']['resolved_path']),'aee4e5da9e022a9cd709176bc423c8b75d451b8a2030d75e922e0c37d0eb1fe6')
    db.read_parquet(str(roster)).create_view('roster')
    bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:ds=[a['session_date'] for a in csv.DictReader(f)]
    after={d:e for d,e in zip(ds,ds[1:]) if '2015'<=d[:4]<='2025'}
    ends=set({d[:7]:d for d in after}.values())
    plan=read(bind(MATRIX/'依据.json','2a610d54b3d0cbad97c7ef32c71d60fb01f55d2950a7e46687f735332945242c'))
    q("""create temp table months as select permaticker::int id,last_month_session::varchar dt,eligibility_reason why,
        eligible,eligibility_unknown unknown0,category_snapshot,exchange_reconstructed,venue_evidence_basis
        from roster where score_month between 201501 and 202512""")
    check(q("select count(*),count(distinct(id,dt)),countif(eligible),countif(unknown0),countif(eligible and unknown0) from months").fetchall()==[(2778864,2778864,346942,55273,0)],'月轴')
    check({d for d, in q("select distinct dt from months").fetchall()}==ends,'末日')
    monthly={d:dict(zip(ids,why)) for d,ids,why in q('select dt,list(id order by id),list(why order by id) from months group by dt').fetchall()}
    q("create temp table rawdays(id int,d varchar,asof_day varchar,why varchar)")
    q("create temp table assigned(id int,d varchar)")
    summary=[];w=21052;month_seen=set()
    for y,files in sorted(plan['matrix'].items()):
        for key in ('array','index'):
            item=files[key];bind(Path(item['path']),item['sha256'])
        ix=read(Path(files['index']['path']));n=len(ix['appointments'])
        with ZipFile(files['array']['path']) as z:
            ids=struct.unpack('<'+str(w)+'q',numeric(z,'native','<i8',(w,),w*8))
            st=bytes(numeric(z,'state','|u1',(n,w),n*w));rs=bytes(numeric(z,'reason','|u1',(n,w),n*w))
        check(len(set(ids))==w,'年度代码')
        pending=[];selected=[]
        for j,a in enumerate(ix['appointments']):
            d=a['observation_session'];e=a['decision_session']
            check(after[d]==e and a['strict_known_at_proven'] is False and a['actual_available_at'] is None,'钟')
            names={v:k for k,v in ix['reason_codes_by_decision_date'][e].items()}
            codes=bytearray([255]*256)
            for code,x in names.items():codes[code]=2 if x.startswith('UNKNOWN_') else int(x=='ELIGIBLE_VENDOR_RECONSTRUCTION')
            states=st[j*w:(j+1)*w];reasons=rs[j*w:(j+1)*w]
            check(reasons.translate(bytes(codes))==states and 255 not in states,'理由')
            if e in ends:
                check({sid:names[b] for sid,b in zip(ids,reasons)}==monthly[e],'同决策日原因 '+e)
                month_seen.add(e)
            pending.extend((ids[m.start()],d,e,names[reasons[m.start()]]) for m in re.finditer(b'\x02',states))
            selected.extend((ids[m.start()],d) for m in re.finditer(b'\x01',states))
            summary.append((d,e,states.count(0),states.count(1),states.count(2)))
        q('insert into rawdays select unnest(?),unnest(?),unnest(?),unnest(?)',[list(x) for x in zip(*pending)])
        q('insert into assigned select unnest(?),unnest(?)',[list(x) for x in zip(*selected)])
    check(month_seen==ends and len(summary)==len(after)==2766 and dict((d,e) for d,e,*_ in summary)==after,'完整日历')
    q("create temp table axis as select unnest(?) d,unnest(?) asof_day,unnest(?) excluded,unnest(?) selected0,unnest(?) unknown0",[list(x) for x in zip(*summary)])
    return pins
def assess(db):
    q=db.execute;facts=lambda sql:[list(z) for z in q(sql).fetchall()]
    q("""create temp table original as select id,d,false monthly,asof_day from assigned join axis using(d)
      union all select id,dt,true,dt from months where eligible""")
    for a,b in [('original','panel'),('panel','original')]:
        check(not q(f'select id,d,monthly,asof_day from {a} except all select id,d,monthly,asof_day from {b} limit 1').fetchall(),'旧池')
    q("""create temp table unresolved as with all0 as (
        select id,d,false monthly,asof_day,why from rawdays union all select id,dt,true,dt,why from months where unknown0)
        select u.*,i.sym,i.lo,i.hi,m.cik,m.ticker,coalesce(m.venue,'UNKNOWN') venue,
        coalesce(b.id is not null,false) separated,false eligible
        from all0 u left join intervals i on i.id=u.id and u.asof_day>=i.lo and u.asof_day<i.hi
        left join master m on m.permaticker=u.id left join (select distinct id,start0,hi,share0 from b) b
        on b.id=u.id and i.lo=b.start0 and i.hi=b.hi and i.sym=b.share0""")
    check(facts("select count(*),count(distinct(id,d,monthly)),countif(monthly) from unresolved")==[[n,n,55273] for n, in q('select sum(unknown0)+55273 from axis').fetchall()],'未知')
    q("""create temp table traces as select g.*,u.why,u.sym,u.cik,u.ticker,u.venue,u.lo,u.hi,u.sym=g.unit0 mapped_unit,
       r.exchange_reconstructed,r.category_snapshot,r.venue_evidence_basis,false eligible
       from g left join unresolved u using(id,d,monthly,asof_day) left join months r on r.id=g.id and g.asof_day=r.dt""")
    check(facts('select count(*),count(distinct(id,d,monthly)) from traces')==[[305,305]],'旧疑点')
    q("""create temp table groups0 as select id,sym,lo,hi,cik,ticker,venue,separated,why,min(asof_day) first0,max(asof_day) last0,
       countif(monthly) months0,countif(not monthly) days0,false eligible from unresolved group by all""")
    return dict(original=facts('select monthly,count(*) from original group by all order by 1'),
       unknown=facts('select why,countif(monthly),countif(not monthly),count(distinct id),countif(sym is null) from unresolved group by all order by 1'),
       alerts=facts('select why,count(*),countif(monthly),countif(mapped_unit) from traces group by all order by 1'),
       after_unit=facts('select why,count(distinct id),sum(months0),sum(days0) from groups0 where separated group by all order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('未知状态','unresolved','id,d,monthly'),('时间轴','axis','d'),('原缺口','traces','id,d,monthly'),('历史区间','groups0','id,lo,hi,sym,why')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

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
from sec_class_ledger import REPORT as LED
from sec_unit_history import ROOT,PACKAGE,RECEIPT,lookup,ZipFile,fetch
from sec_unit_batch import receipt,REPORT as B,NAMES
from sec_units_review import table,compact
def cases(db):
    for r,k,n in [(LED,'全部区间','roles'),(receipt(NAMES),'反向全表','inv'),(B,'股类原点','pt')]:
        p=r.parent/(k+'.parquet')
        check(sha(p)==read(r)['files'][p.name],'核查依据')
        db.read_parquet(str(p)).create_view(n)
    return db.execute("""with g as (select r.id,r.sym0,r.lo,r.hi,r.company,i.adsh,i.anchor,i.day0::varchar d,i.title0,
       r.unit_n,r.other0,r.event_status,r.side0,i.inconsistent,i.venue0,
       regexp_matches(lower(trim(i.title0)),'^(new +|sub)?units?([:,. (]|$)') tag,
       row_number() over(partition by r.id,r.lo order by i.day0,i.adsh,i.anchor) rn,
       row_number() over(partition by r.id,r.lo order by i.day0 desc,i.adsh desc,i.anchor desc) rev
       from roles r join inv i using(id,sym0,lo,hi,company) where r.route0='CLASS_ALERT' and i.id_state='MATCH' and (i.in_day or i.in_month))
       select * from g where (unit_n=0 or other0>0 or inconsistent or venue0<>'NASDAQ' or rn=1 and event_status is null)
        and (not tag or inconsistent or venue0<>'NASDAQ' or rn=1 or rev=1) order by id,lo,adsh,anchor""").fetchall()
def indexed(wanted):
    keys={(int(v[4]),v[5].replace('-','')) for v in wanted}
    with ZipFile(PACKAGE) as z:
        files={(c,r[3].split('/')[1]):r for c in sorted({a for a,k in keys}) for r in lookup(z,c) if (c,r[3].split('/')[1]) in keys}
    check(keys==files.keys(),'原件目录')
    return files
from sec_class_ledger import OLD,MIX,inputs,VALID,WIN,CHAIN,CAL
from sec_unit_segments import REPORT as PRIOR
from collections import Counter
from datetime import date
import hashlib
DEST=OUT/'单位类型判定'
REPORT=DEST/'原件冲突与资格范围.json'
POLICY=dict(BASE,目标='按确切证券、代码区间和判定日定位组合单位误纳。保留可能受影响的普通股及不确定日期。',
 范围='逐段覆盖108个区间。清单中的季度证据不足、混合申报标题、无事件来源的风险组回查原件。标记末段、跨证券窗口与同公司其他证券，均不改原始值。',
 输入='历史申报、季度证券清单、交易所原件、有效区间、公司行动、交易日及实际输入批次，保留原始键。',
 判断规则='同段申报标题和独立季度类别对齐后检查冲突，混合标题逐件用同一行的可见代码定位。无季度锚点要有不同来源的事件和申报原件，仍不可拼接其他编号。相邻季度不能替代当日证据。',
 输出='逐区间依据、旧观察范围外更正、原用途复验并集、边界待查、剩余普通股线索、触发的横截面与收益标签。',
 业务边界='仅事后核证证券类别，实际历史接收和交易可行性未放行。当期分类保留旧来源的缺口。未自动修订价格和财务数值。原始证券和已退市记录全部保留。',
 独立验收='原始输入按每个模型观察键双向对账，保留更正前后差异、对照和回退。')
def init(db):
    pins=inputs(db)
    for f,h,names in [(LED,'71d005b42d440d7edd2a646fd6995dfa25c624559058097ec86b6f35c53a0e92',[('交易日','daily'),('末段','edge0'),('前后代码','trans'),('封面证据','shown')]),
      (MIX,'1684c8a4ea98bb740e9473cb1261508c3428c4e1e729b92ccc3341582182f905',[('逐项归类','rest')]),
      (OLD,'ed5db427abdbb60b4edfd2ffe2b22ce45781d2b593b594b55db633eb7809105a',[('资格调整并集','adj'),('复验并集','pending')]),
      (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('用途影响','usg')]),
      (receipt(NAMES),'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910',[]),
      (B,'160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe',[])]:
        check(sha(f)==h,'版本');pins[str(f)]=h
        for k,n in names:
            p=f.parent/(k+'.parquet')
            check(sha(p)==read(f)['files'][p.name],'读取')
            pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(n)
    for p in [PACKAGE,RECEIPT,CAL]:
        check(sha(p)==read(LED)['source'][str(p)],'原始版本');pins[str(p)]=sha(p)
    import gzip,csv
    with gzip.open(CAL,'rt') as f:ds=[r['session_date'] for r in csv.DictReader(f)]
    db.execute("create temp table cal as select d,lead(d) over(order by d) next_session from (select unnest(?) d)",[ds])
    wanted=cases(db);files=indexed(wanted)
    for f,k in [(LED,'全部区间'),(receipt(NAMES),'反向全表'),(B,'股类原点')]:
        p=f.parent/(k+'.parquet');pins[str(p)]=read(f)['files'][p.name]
    check(len(files)==len(wanted)==56 and len({r[:3] for r in wanted})==29,'深查样本')
    check(hashlib.sha256(''.join(p+sha(ROOT/p) for p in sorted(r[3] for r in files.values())).encode()).hexdigest()=='69d675f899753c00627c1c8b4a67189dd66a44f952b5598ff898959015ff6289','原包')
    proofs=[]
    for i,s,l,h,c,a,n,d,title,uq,no,event,side,w,v,tag,rn,rev in wanted:
        header=files[int(c),a.replace('-','')];r=header[3]
        p=ROOT/r;meta=p.with_suffix('.htm.json')
        check(sha(p)==read(meta)['sha256'] and read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+r,'申报')
        for f in [p,meta]:pins[str(f)]=sha(f)
        hit=table(p,s)
        unit=len(hit)==1 and bool(hit[0]['raw_lines']) and compact(hit[0]['title']).startswith(('unit','subunit','newunit'))
        proofs.append(dict(id=i,sym=s,lo=l,hi=h,anchor=n,file=r,adsh=a,stamp=header[-1],day=d,tag=tag,title=title,rows=hit,unit=unit))
    db.execute('create temp table sample as select unnest(?) id,unnest(?) lo,unnest(?) tag,unnest(?) unit',
        [[r[key] for r in proofs] for key in ['id','lo','tag','unit']])
    return pins,proofs
def assess(db):
    q=db.execute
    def facts(sql):return [list(x) for x in q(sql).fetchall()]
    check(facts("select count(*),countif(unit),countif(not tag) from sample")==[[56,56,13]],'原件交叉')
    check(not q("""select 1 from roles r join trans t on t.id=r.id and t.lo=r.lo
       where t.neighbor='SAME_SYMBOL' and t.other_hi>r.lo and t.other_lo<r.hi limit 1""").fetchall(),'代码同时重复')
    q("""create temp table terminals as select r.id,r.sym0,r.lo,r.hi,a.date,a.action,
       a.date::date+1=r.hi::date on_last_day,false eligible from roles r join acts a on a.ticker=r.ticker and a.date>r.lo and a.date<r.hi
       where a.action<>'relation'""")
    check(facts("select action,count(*),countif(not on_last_day) from terminals group by 1 order by 1")==
       [['bankruptcyliquidation',2,0],['delisted',37,0],['regulatorydelisting',3,0]],'非末日身份变动另查')
    q("""create temp table handoff as select r.id,r.sym0,r.lo,r.hi,r.side0,r.boundary,g.id companion,g.sym share_code,g.lo share_lo,
       t.other_id,t.other_company,t.other_lo,t.other_hi from roles r join intervals g on r.event_id=g.id and r.boundary=g.lo and g.sym<>r.sym0
       join trans t on t.id=r.id and t.lo=r.lo and t.neighbor='SAME_SYMBOL' and t.other_company=r.company
        and (r.side0='BEFORE' and t.other_lo=r.hi and r.boundary=r.hi or r.side0='AFTER' and t.other_hi=r.lo and r.boundary=r.lo)
       where r.route0='CLASS_ALERT' and r.unit_n=0""")
    check(facts("select count(*),count(distinct(id,lo)),countif(side0='BEFORE') from handoff")==[[17,17,16]],'同日拆分')
    notices=read(LED)['removed']
    for s in ('REVBU','EVLVU'):
        rows0=[t for t in notices if t['symbol']==s]
        check(len(rows0)==1 and rows0[0]['description']=='Unit','独立摘牌 '+s)
    check(all(any(t['symbol']==sym and t['available'] and t['description'].lower()==desc for t in notices)
        for sym,desc in [('ATSPT','subunit'),('ATSPU','unit')]),'两种单位')
    q("""create temp table decision as with g as (select id,lo,count(*) sampled,countif(not tag and unit) corrected from sample group by all),
      z as (select id,lo,count(*) n0,countif(variants) var_n,countif(inconsistent) conflicts,countif(venue0<>'NASDAQ') alt from pt group by all),
      issues as (select r.*,z.n0,z.var_n,z.alt,z.conflicts,g.sampled,g.corrected,h.share_code,
       case when r.route0='PRIOR_QUEUE' then 'ALREADY'
         when r.share_n>0 then 'SHARE_CONFLICT'
         when z.var_n>0 or z.n0<>r.units or r.unclear_n>0 or r.slot_n>1 then 'REVIEW'
         when r.route0='CLASS_ALERT' and r.unit_n>0 and r.other0=0 and z.alt=0 and z.conflicts=0 then 'QUARTER_TITLE'
         when r.route0='CLASS_ALERT' and r.unit_n>0 and r.other0>0 and g.corrected=r.other0 then 'VISIBLE_ROW'
         when r.route0='CLASS_ALERT' and h.share_code is not null and g.sampled>0 and r.other0=0 then 'HANDOFF_COVER'
         when r.unit_n>0 and r.class0 in ('UNIT','SUBUNIT') and r.variants0=1 and r.other0=0 then 'FILING_QUARTER'
         when r.unit_n>0 and r.class0='UNIT' and r.variants0=1 and r.sym0 in ('ATSPU','SVSVU') then 'RESOLVED_TITLE'
         when r.class0='UNIT' and r.lines0>=2 and r.sym0 in ('REVBU','EVLVU') and r.other0=0 then 'FORM25_COVER'
         else 'REVIEW' end rule0
        from roles r join z using(id,lo) left join g using(id,lo) left join handoff h using(id,lo))
       select *,rule0 not in ('ALREADY','SHARE_CONFLICT','REVIEW') revise from issues""")
    check(facts("select count(*),countif(revise),countif(rule0='ALREADY'),countif(rule0='SHARE_CONFLICT'),countif(use_allowed) from decision")==[[108,97,5,6,0]],'区间分组')
    for sym,amount in [('ATSPU',4),('SVSVU',3)]:
        z=[r for r in read(MIX)['proof'] if r['symbol']==sym]
        check(len(z)==amount+2 and all(r['visible']==['UNIT'] for r in z) and sum(r['disputed'] for r in z)==amount,'混合标题')
    q("""create temp table fix as select p.*,r.sym0,r.company,r.lo,r.hi,r.rule0,r.ticker,r.route0,t.next_session,
          'UNIT_OR_SUBUNIT' verified_role,true old_in_scope,false corrected_in_scope,false eligible
       from decision r join panel p on r.id=p.id and p.asof_day>=r.lo and p.asof_day<r.hi
       join daily v on v.id=p.id and v.d=p.asof_day and v.found join cal t on p.asof_day=t.d
       where r.revise""")
    check(facts("select count(*),count(distinct (id,monthly,d)),countif(monthly),count(known_from),countif(eligible) from fix")==[[30620,30620,1397,0,0]],'原观察')
    q("""create temp table change_list as select * from adj union all by name select id,if(monthly,'month','day') as clock,
        d observation,asof_day decision,next_session,1 old_state,'ELIGIBLE_VENDOR_RECONSTRUCTION' old_reason,
        'NASDAQ' old_venue_hint,'NASDAQ' new_venue_hint,null market_candidate,'UNIT_NOT_COMMON' issue,'EXCLUDE_UNIT_ONLY' restriction,
        null historical_vendor_known_at,false use_allowed from fix""")
    q("""create temp table affected as with g as (
       select id,d,asof_day,monthly,cutoff_utc,sym0,lo,rule0,if(monthly,'MOM12_1','ROC10') purpose,a_change input_mask from fix
       union all select id,d,asof_day,monthly,cutoff_utc,sym0,lo,rule0,if(monthly,'GP_AT','NATR14'),b_change from fix)
       select g.*,u.admission prior_admission,r.delta direct_evidence,r.prev_window from g left join usg u using(id,d,asof_day,purpose,cutoff_utc)
       left join rest r using(id,d,asof_day,purpose,cutoff_utc)""")
    q("""create temp table queue1 as select * from pending union all by name select id,d,asof_day,purpose,input_mask,
       'UNIT_NOT_COMMON' venue_hold,'SCOPE_108' stage0 from affected""")
    q("""create temp table hold as select r.*,d.share_n,d.class0,d.rule0,'KEEP_UNTIL_RESOLVED' disposition
        from rest r join decision d using(id,sym0,lo,hi) where not d.revise""")
    q("""create temp table impact as select p.d,p.monthly,p.asof_day,count(*) prior_n,countif(f.id is null) after_new_only,
       countif(f.id is not null) affected,true review_rank,true review_returns,false eligible from panel p
       join (select distinct d,monthly,asof_day from fix) t using(d,monthly,asof_day) left join fix f using(id,d,monthly,asof_day) group by all""")
    check(facts("select count(*),count(distinct (id,clock,observation)),countif(use_allowed) from change_list")==[[41669,41669,0]],'资格并集')
    check(facts("select count(*),count(distinct (id,d,purpose)) from queue1")==[[207258,207258]],'用途复验')
    check(facts("select count(*),count(distinct id),countif(eligible) from hold")==[[8034,6,0]],'冲突不外推')
    check(facts("select sum(affected),sum(prior_n-after_new_only) from impact")==[[30620,30620]],'影响')
    return dict(rollup=facts("select rule0,count(*),sum(exposures) from decision group by 1 order by 1"),
        usage=facts("select purpose,count(*),countif(prior_admission),count(direct_evidence) from affected group by 1 order by 1"),
        controls=facts("select sym0,count(*),count(distinct asof_day) from hold group by 1 order by 1"),
        impact=facts("select monthly,count(*),sum(affected) from impact group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,proof=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('末日事件','terminals','id,lo,action'),('范围规则','decision','id,lo'),('同日交接','handoff','id,lo'),('分段更正','fix','id,d,monthly'),('资格调整并集','change_list','id,clock,observation'),
          ('实际依赖','affected','id,d,purpose'),('复验并集','queue1','id,d,purpose'),('股类冲突','hold','id,d,purpose'),('受影响横截面','impact','monthly,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,proof=proof,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

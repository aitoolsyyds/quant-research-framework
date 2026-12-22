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
from issuer_facts_units import REPORT as UNITS,MATCH
from issuer_period_roll import REPORT as ROLL
from filing_period_index import source
from collections import defaultdict,Counter
DEST=OUT/'报告期与币种独立重放'
REPORT=DEST/'同日可见性及原币差异.json'
POLICY=dict(BASE,目标='对报告期不一致及原件货币不同的记录，逐件核对原始资产、毛利、其他列报版本及仍需复核的观察。',
 范围='254个待对照申报关联键和184项披露币种与财报名册不同的原行。全部历史窗口按已存输入数组反向验证。',
 输入='完整实际CIK成员，原件表单、货币、申报日、起止日、原始数字及版本，旧截止，两版受理记录。',
 判断规则='不从金额相等推出货币或报告期。原申报与其他版本分开，比较版本仅在两版都有受理且早于对应观察时作线索。遗漏的报送版本与无证保留。',
 业务边界='只追查当前两类风险。供应商到达、连续性和换算依据独立查。未生成更正或有效训练记录。',
 输出='争议字段原始数组、候选与原申报号、历史月末使用和受理时点分布，保留错期与多币种风险。',
 独立验收='按原始JSON重建申报、期间与币种计数。旧观察键逐项双向比较。保留未知、时间跨界及晚到。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    db.execute("set timezone='UTC'")
    for doc,h,views in [(UNITS,'6f79219e5cdd50b7adedc08516683004a6c1018a452e17c1111e2598a9f2fadc',
       {'ev':'原行单位','p':'窗口引用','w':'证券月','raw0':'事实原值','check0':'申报原币'}),
       (MATCH,'b1318b8127d3434149fde747ba7facb1f59ac49221c82416e2c551c8802b6065',{'s':'逐申报','ref0':'旧引用'}),
       (ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'clock0':'两版时间'}),
       (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',{'t':'逐月字段'})]:
        pin(doc,h)
        for v,key in views.items():
            path=doc.parent/(key+'.parquet')
            pin(path,read(doc)['files'][path.name]);db.read_parquet(str(path)).create_view(v)
    pin(source.resolve(),'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e')
    db.execute("""create temp table required as select s.idx,s.company,s.acc,s.kind,s.filing,s.actual,s.bucket,
       e.reportperiod,e.start0,e.price_ccy,e.directory_ccy,e.assets,e.gp,
       coalesce(e.assets_ccy<>e.directory_ccy or e.gross_ccy<>e.directory_ccy,false) as unit_gap
       from s join ev e using(idx) where s.linked and ((s.bucket is not null and s.bucket<>'PRIOR_COVER')
        or e.assets_ccy<>e.directory_ccy or e.gross_ccy<>e.directory_ccy)""")
    return pins

def rebuild(db):
    q=db.execute;targets=defaultdict(list)
    for i,co,acc,form,filed,end,bucket,rp,start,unit,ccy,asset,gross,gap in q('from required').fetchall():
        targets[co].append((i,acc,form,filed,end,bucket,rp,start,unit,asset,gross,gap))
    original=[];visible=[];buckets=Counter()
    with ZipFile(source) as z:
        for co,group in sorted(targets.items()):
            member='CIK'+co+'.json'
            data=json.loads(z.read(member),parse_float=Decimal)
            check(str(data['cik']).zfill(10)==co,'主体')
            by_date=defaultdict(list);by_report=defaultdict(list)
            for ns in ('us-gaap','ifrs-full'):
                for tag in ('Assets','GrossProfit'):
                    for u,series in data['facts'].get(ns,{}).get(tag,{}).get('units',{}).items():
                        for j,r in enumerate(series):
                            key=(r['accn'],ns,tag,u,str(j),r.get('start') or None,r['end'],r['filed'],r['form'],Decimal(r['val']))
                            by_report[r['accn']].append(key)
                            by_date[tag,key[5],r['end']].append(key)
            for i,acc,form,filed,end,bucket,rp,start,unit,asset,gross,gap in group:
                amounts=defaultdict(list);has=False
                for k in by_report[acc]:
                    _,ns,tag,u,pos,st,dt,fd,f,val=k
                    if tag=='Assets' and u==unit:has=True
                    if (filed,form)!=(fd,f):continue
                    if tag=='Assets' and st is None and u==unit:amounts[dt].append(val)
                    if dt==rp and (tag=='Assets' and st is None or tag=='GrossProfit' and start and st==start):
                        original.append((i,co,*k))
                if bucket and bucket!='PRIOR_COVER':
                    a=amounts[rp];b=amounts[end]
                    result='AMBIGUOUS' if max(len(a),len(b))>1 else 'BOTH' if a==b==[asset] else 'ASSET_INPUT' if a==[asset] else 'ASSET_INDEX' if b==[asset] else 'NO_LINKED_VALUE' if has else 'NO_UNIT_BALANCE'
                    check(result==bucket,'原报资产定位 '+str(i));buckets[result]+=1
                for tag,st,amount in [('Assets',None,asset),('GrossProfit',start,gross)]:
                    if tag=='GrossProfit' and not st:continue
                    for k in by_date[tag,st,rp]:
                        if k[0]!=acc:visible.append((i,co,acc,*k,k[-1]==amount if amount is not None else None))
    check(sum(buckets.values())==254,'日期队列')
    q("""create temp table orig(idx bigint,company varchar,acc varchar,ns varchar,tag varchar,unit varchar,pos varchar,
       start0 varchar,end0 varchar,day0 varchar,kind varchar,val decimal(38,8))""")
    q("""create temp table alternatives(idx bigint,company varchar,original_acc varchar,acc varchar,ns varchar,tag varchar,
       unit varchar,pos varchar,start0 varchar,end0 varchar,day0 varchar,kind varchar,val decimal(38,8),same_value boolean)""")
    db.executemany('insert into orig values (?,?,?,?,?,?,?,?,?,?,?,?)',original)
    db.executemany('insert into alternatives values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',visible)
    q("""create temp view actual0 as select r.idx,r.company,r.acc,r.taxonomy_ns ns,r.tag,r.unit,r.position_idx pos,
        r.start_day start0,r.end_day end0,d.filing,d.kind,r.value0 from raw0 r join required d using(idx,company,acc)""")
    for a,b in [('orig','actual0'),('actual0','orig')]:
        check(not q(f'from {a} except all from {b}').fetchall(),'披露事实')
    return dict(buckets)

def assess(db):
    q=db.execute
    def rows(s):return [list(r) for r in q(s).fetchall()]
    results=rebuild(db)
    q("""create temp view exp as select security_id,d,cutoff,route,unnest(ids) idx from t""")
    for a,b in [('exp','p'),('p','exp')]:
        check(not q(f'select security_id,d,cutoff,route,idx from {a} except all select security_id,d,cutoff,route,idx from {b}').fetchall(),'引用数组')
    q("""create temp table versions as select v.*,c.earlier,c.later,c.clock0,
        c.kind=v.kind and c.filing=v.day0 and c.clock0='SAME' matched_header,false eligible
        from alternatives v left join clock0 c using(company,acc)""")
    q("""create temp table trace as select p.idx,p.security_id,p.d,p.cutoff,p.last_period,r.acc,r.company,r.bucket,r.unit_gap,
         e.assets_ccy,e.gross_ccy,r.directory_ccy,r.price_ccy,w.unit_state,
         v.acc other_acc,v.tag,v.unit,v.val,v.same_value,v.start0,v.end0,v.pos,v.ns,v.earlier,v.later,
         case when v.acc is null then 'NOT_FOUND' when not coalesce(v.matched_header,false) then 'OTHER_HEADER'
          when v.later>=p.cutoff then 'TOO_LATE' else 'RECEIVED_BEFORE' end comparison,false eligible
         from p join required r using(idx) join ev e using(idx,security_id) join w using(security_id,d)
         left join versions v on v.idx=p.idx and v.company=r.company and r.acc=v.original_acc
            and (v.tag='GrossProfit' or p.last_period)""")
    q("""create temp table exposure as select idx,security_id,d,acc,company,unit_gap,bucket,unit_state,last_period,
         countif(comparison='RECEIVED_BEFORE') prior_count,countif(comparison='TOO_LATE') later_count,
         countif(comparison='OTHER_HEADER') unknown_time,
         countif(comparison='RECEIVED_BEFORE' and same_value) prior_equal,
         countif(comparison='TOO_LATE' and same_value) later_equal,false eligible
         from trace group by all""")
    check(rows("""select count(*),count(distinct (security_id,d)),countif(eligible) from exposure
         where bucket is not null and bucket<>'PRIOR_COVER'""")==[[988,736,0]],'原期间窗口')
    check(rows("""select count(*),count(distinct (security_id,d)),countif(eligible) from exposure
         where unit_gap""")==[[601,453,0]],'原币窗口')
    check(rows("""select count(distinct (security_id,d)) from exposure where unit_state='MIXED'""")==[[10]],'混用风险')
    return dict(periods=results,scope=rows("""select count(*),count(distinct idx),count(distinct company),countif(unit_gap) from required""")[0],
       positions=rows("""select unit_gap,coalesce(bucket,'UNIT_ONLY'),count(*),countif(prior_count>0),
         countif(later_count>0),countif(prior_equal>0),countif(later_equal>0),countif(unknown_time>0)
         from exposure group by 1,2 order by 1,2"""),other=rows('select count(*),count(distinct acc) from versions')[0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原始数组','orig','idx,company,acc,ns,tag,unit,pos'),('其他列报','versions','idx,company,original_acc,acc,ns,tag,unit,pos'),('逐次引用','trace','idx,d,acc,other_acc,ns,tag,unit,pos'),('实际影响','exposure','idx,d,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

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
from issuer_facts_mixed import REPORT as MIX,UNITS,REPLAY
from issuer_facts_scan import REPORT as MATCH
DEST=OUT/'财报申报风险完整索引'
REPORT=DEST/'窗口风险与多候选复验.json'
POLICY=dict(BASE,目标='将申报风险和可比金额分别聚合，防止多候选输入的日期冲突在证券月汇总中丢失。',
 范围='全部163042个原关联与替代申报候选、155999个可能的原行、210700个被旧运行实际引用的证券月。',
 输入='全部候选逐申报核验、双版本受理、逐项窗口、原币差异、历史多币种原报与反向观察数组。',
 判断规则='一项原输入只要任意已关联申报有日期风险就标记。不得因多候选未选择就丢失风险。备选版本只作核对，不继承为实际输入。按证券月、原行、申报分别去重。',
 业务边界='替代原币月表中的 date_risk 及汇总日期计数。唯一申报金额和原币回执继续复用。日期风险不代表数值错误，未报警不放行。',
 输出='全量证券月及引用级风险、单一候选漏标差集、按候选版本独立反向核对，给出旧归档月度输入的查询路径。',
 独立验收='从历史输入数组展开，直接命中所有争议申报原位置，与按原行聚合的新表双向差集。验证包含7个多候选原行和31个月份。')
def init(db):
    db.execute("set timezone='UTC'")
    pins={}
    for r,h,vs in [(MIX,'26004acc54f5b62cad2273d5b962112902382df2645843fd3f597176a5d54dc1',{'u0':'历史引用'}),
        (UNITS,'6f79219e5cdd50b7adedc08516683004a6c1018a452e17c1111e2598a9f2fadc',{'e':'原行单位','p':'窗口引用','w':'证券月','r':'申报原币'}),
        (MATCH,'b1318b8127d3434149fde747ba7facb1f59ac49221c82416e2c551c8802b6065',{'s':'逐申报','o':'旧引用'}),
        (REPLAY,'a94146919b758069937a3f6b56b1a51ff1fa1b486d8de3795a74a4f6a88ea349',{'a':'实际影响'}),
        (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',{'t':'逐月字段'})]:
        check(sha(r)==h,'来源');pins[str(r)]=h
        for v,k in vs.items():
            f=r.parent/(k+'.parquet');check(sha(f)==read(r)['files'][f.name],'文件')
            pins[str(f)]=sha(f);db.read_parquet(str(f)).create_view(v)
    return pins
def assess(db):
    q=db.execute
    def rows(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table flags as select e.idx,e.security_id,e.ticker,e.new_code,e.reportperiod,e.filed,
        e.dimension,e.uses,e.linked_count,e.state0,e.code_shift,e.currency_gap,
        count(*) filter(where s.linked and s.bucket is not null and s.bucket<>'PRIOR_COVER') date_issues,
        count(*) filter(where s.linked and s.bucket='ASSET_INDEX') index_matches,
        count(*) filter(where s.linked and s.bucket='ASSET_INPUT') input_matches,
        count(*) filter(where s.linked and (r.assets_ccy<>e.directory_ccy or r.gross_ccy<>e.directory_ccy)) unit_issues,
        count(*) filter(where not s.linked and (r.assets_ccy<>e.directory_ccy or r.gross_ccy<>e.directory_ccy)) alternative_units,
        count(*) filter(where s.linked and s.clock0<>'SAME') timing_issues,count(*) filter(where s.linked and s.company<>e.cik) identity_issues,
        false eligible from e left join s using(idx) left join r on r.idx=s.idx and r.company=s.company and r.acc=s.acc
        group by all""")
    q("""create temp table trace as select p.*,f.* exclude(idx,security_id,state0,code_shift,currency_gap,eligible)
           from p join flags f using(idx,security_id)""")
    q("""create temp table roll as select security_id,d,count(*) filter(where date_issues>0) date_risk,
          count(*) filter(where index_matches>0) index_risk,count(*) filter(where input_matches>0) input_risk,count(*) filter(where unit_issues>0) unit_risk,
          count(*) filter(where alternative_units>0) separate_alternatives,count(*) filter(where timing_issues>0) clock_risk,
          count(*) filter(where identity_issues>0) company_risk,count(*) filter(where linked_count>1) multiple,
          count(*) filter(where linked_count=0) unlinked,count(*) filter(where uses=0) impossible
          from trace group by 1,2""")
    q("""create temp table final as select w.* exclude(date_risk),w.date_risk previous_date_risk,
           x.* exclude(security_id,d),w.date_risk<>x.date_risk changed
        from w join roll x using(security_id,d)""")
    q("""create temp table control as with use0 as (select security_id,d,unnest(ids) idx from t)
        select u.security_id,u.d,u.idx,a.acc,a.company,a.unit_gap,a.bucket from use0 u join a using(security_id,d,idx)""")
    check(rows('select count(*),count(distinct idx),sum(uses),sum(date_issues),sum(unit_issues),sum(alternative_units) from flags')
       ==[[155999,155999,660964,254,184,28]],'全部备选')
    check(rows('select count(*),count(distinct (security_id,d,idx)),count(*) filter(where eligible) from trace')==[[660964,660964,0]],'实际输入')
    check(rows("""select count(*),count(distinct (security_id,d)),count(*) filter(where date_risk>0),count(*) filter(where index_risk>0),count(*) filter(where unit_risk>0),
             count(*) filter(where multiple>0),count(*) filter(where unit_state='MIXED'),count(*) filter(where changed),count(*) filter(where impossible>0 or eligible) from final""")
       ==[[210700,210700,736,236,453,757,10,31,0]],'证券月')
    for field,cond in [('date_risk',"bucket is not null and bucket<>'PRIOR_COVER'"),('index_risk',"bucket='ASSET_INDEX'"),
         ('input_risk',"bucket='ASSET_INPUT'"),('unit_risk','unit_gap')]:
        check(not q(f"""with grouped as (select security_id,d,count(distinct idx) n0 from control where {cond} group by 1,2)
             select 1 from grouped full join final using(security_id,d) where coalesce(n0,0) is distinct from {field} limit 1""").fetchall(),field)
    for left,right in [('o','control'),('control','o')]:
        check(not q(f"""select security_id,d,idx,company,acc from {left} where bucket is not null and bucket<>'PRIOR_COVER'
              except all select security_id,d,idx,company,acc from {right} where bucket is not null and bucket<>'PRIOR_COVER'""").fetchall(),'日期对应')
    q("""create temp table changes as select t.idx,t.security_id,t.d,t.ticker,t.linked_count,t.date_issues,w.previous_date_risk,w.date_risk
       from trace t join final w using(security_id,d) where w.changed and t.date_issues>0 and t.linked_count>1""")
    check(rows('select count(*),count(distinct idx),count(*) filter(where previous_date_risk<>0 or date_risk<>1) from changes')==[[31,7,0]],'回归')
    return dict(coverage=rows("""select count(*),count(*) filter(where date_risk>0),count(*) filter(where input_risk>0),count(*) filter(where index_risk>0),
          count(*) filter(where unit_risk>0),count(*) filter(where company_risk>0),count(*) filter(where clock_risk>0),count(*) filter(where multiple>0),count(*) filter(where unlinked>0)
          from final""")[0],changes=rows('select ticker,count(distinct idx),count(*) from changes group by 1 order by 1'),
      controls=rows("""select unit_state,count(*),count(*) filter(where date_risk>0),count(*) filter(where unit_risk>0) from final group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('逐原行','flags','idx'),('月度输入','trace','security_id,d,idx'),('证券月风险','final','security_id,d'),('日期补标','changes','security_id,d,idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

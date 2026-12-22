"""Scope master-currency disagreement by exact record, accession, unit and realized score use."""
from verify_receipt_selected_v321 import OUT,ACC,ANNUAL,RAW_INDEX
from receipt_inputs_v321 import *
from rank_direct_ary_v321 import ROOT0,RANKS,PROOF0,DATA
from predecessor_gp_v321 import load_inputs
from zipfile import ZipFile
from collections import defaultdict
from datetime import date
from decimal import Decimal
PROGRAM=Path(__file__).resolve()
BASE=OUT/('币种影响-'+sha(PROGRAM)[:12])
def original(z,cik):
    f='CIK'+cik+'.json'
    out=defaultdict(list)
    if f not in z.namelist():return out
    d=json.loads(z.read(f))
    check(int(d['cik'])==int(cik),'member')
    for ns,fields in [('us-gaap',['GrossProfit','Assets']),('ifrs-full',['GrossProfit','Assets'])]:
        for field in fields:
            for u,facts in d['facts'].get(ns,{}).get(field,{}).get('units',{}).items():
                for r in facts:
                    if field=='Assets' and 'start' in r:continue
                    duration=0 if 'start' not in r else 1+(date.fromisoformat(r['end'])-date.fromisoformat(r['start'])).days
                    out[r['accn'],r['end'],r['form'],r['filed']].append([field,u,str(r['val']),duration,ns])
    return out
def detail(db,pins):
    q=db.execute
    item=read(RAW_INDEX)['pins']['财报版本']
    db.read_parquet(bind(Path(item['path']),item['sha256'],pins)).create_view('versions0')
    items=q("""select a.ordinal,a.first_cik,a.first_master,a.dimension,l.accession,l.reportperiod,l.form,l.filed,v.gp,v.assets,
               l.cik,l.amended,l.clock_conflict,l.subjects
               from alerts a join versions0 v on a.ordinal=v.ordinal and a.security_id=v.security_id
               left join 原报时间引用 l on l.idx=a.ordinal and l.security_id=a.security_id order by a.first_cik,a.ordinal""").fetchall()
    check(len(items)==1360,'all')
    z,=[Path(f) for f in read(ANNUAL/'年报补证.json')['inputs'] if f.endswith('companyfacts.zip')]
    bind(z,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    records=[]
    with ZipFile(z) as raw:
        cache={}
        for idx,cik,unit,dim,acc,p,form,day,gp,assets,issuer,rev,conflict,subjects in items:
            if not acc:state='NO_ACCESSION'
            elif issuer!=cik or rev or conflict or subjects!=1:state='LINK_REVIEW'
            else:state='CONTEXT_REVIEW'
            cur=None
            facts=[]
            if state=='CONTEXT_REVIEW':
                if cik not in cache:cache[cik]=original(raw,cik)
                for r in cache[cik][acc,p,form,day]:
                    if r[0]=='Assets' or (350<=r[3]<=380 if dim=='ARY' else 80<=r[3]<=100):facts.append(r)
                units={r[1] for r in facts}
                values={r[0]:r[2] for r in facts}
                if len(facts)==2 and len(units)==1 and set(values)=={'GrossProfit','Assets'}:
                    cur=next(iter(units))
                    if gp and assets and Decimal(gp)==Decimal(values['GrossProfit']) and Decimal(assets)==Decimal(values['Assets']):
                        state='MASTER_UNIT_MATCH' if cur==unit else 'OTHER_UNIT_MATCH'
                    else:state='VALUE_REVIEW'
            records.append((idx,acc,form,state,cur,json.dumps(facts,sort_keys=True)))
    q('create temp table docs as select '+','.join('unnest(?) '+k for k in 'ordinal accession form evidence fact_unit context_rows'.split()),[list(r) for r in zip(*records)])
def run():
    guard(OUT,3<<30)
    with connect() as db,TemporaryDirectory(dir=OUT) as t:
        q=db.execute
        tmp=Path(t)/'stage'
        tmp.mkdir()
        pins={}
        load_inputs(db,pins)
        for f,h in [(OUT/'核对.json','ccdeb29bd4e8808db5b5489de55df810087852c92a0623b1aa3912ef59824f06'),
          (RANKS,'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd'),
          (RAW_INDEX,'7838568f002e859f047e59fd60616722ac030bdc5c080d8f223b3442729fcaa8'),
          (ANNUAL/'年报补证.json','b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73')]:bind(f,h,pins)
        for r,n,v in [(OUT/'核对.json','币种复核范围.parquet','alerts'),(RANKS,'月末全榜.parquet','annual0')]:
            db.read_parquet(bind(r.parent/n,read(r)['files'][n],pins)).create_view(v)
        detail(db,pins)
        q("""create temp table legs0 as with raw as (select d,security_id,unnest(ids) idx from 长线逐键)
            select 'MIXED' branch,b.d,b.sid,b.g_rank,b.eq_rank,raw.idx from board b join raw on raw.security_id=b.sid and b.d=raw.d
              join alerts a on raw.idx=a.ordinal and a.security_id=b.sid
            union all select 'DIRECT_ARY',b.d,b.sid,b.g_rank,b.eq_rank,b.idx from annual0 b join alerts a on a.ordinal=b.idx and a.security_id=b.sid""")
        check(q("""select count(*),count(distinct idx),count(eq_rank),countif(g_rank<=20),
            countif(accession=? and evidence='OTHER_UNIT_MATCH' and fact_unit='USD' and branch='DIRECT_ARY')
            from legs0 join docs on idx=ordinal where g_rank is not null""",[ACC]).fetchone()==(6,1,0,0,6),'used scores')
        q("""create temp table report0 as select a.*,d.* exclude(ordinal),coalesce(l.mixed,0) mixed_scores,coalesce(l.annual,0) annual_scores,
          case when d.accession=? and a.dimension='ARY' and d.fact_unit='USD' and d.evidence='OTHER_UNIT_MATCH'
            then 'ORIGINAL_USD_ONLY' else 'HOLD_UNIT_REVIEW' end disposition,false eligible
          from alerts a join docs d using(ordinal) left join
             (select idx,count(*) filter(branch='MIXED' and g_rank is not null) mixed,
             count(*) filter(branch='DIRECT_ARY' and g_rank is not null) annual from legs0 group by idx) l on l.idx=a.ordinal""",[ACC])
        check(q("select count(*),count(distinct ordinal),countif(disposition='ORIGINAL_USD_ONLY') from report0").fetchone()==(1360,1360,1),'review scope')
        stats={}
        for k,sql in [('impact','select branch,count(distinct (d,sid)),count(g_rank),count(eq_rank),countif(g_rank<=20) from legs0 group by 1 order by 1'),
                      ('currency','select evidence,count(*),count(annual_scores) filter(annual_scores>0) from report0 group by 1 order by 1')]:
            stats[k]=[list(r) for r in q(sql).fetchall()]
        q("copy (select * from report0 order by security_id,ordinal) to ? (format csv,header)",[str(tmp/'币种差异与选报.csv')])
        csvfile(tmp/'历史影响.csv',['分支 引用月股 有毛利名次的引用 有等权名次的引用 毛利前20'.split(),*stats['impact']])
        save(tmp,BASE,PROGRAM,pins,read(OUT/'核对.json')['times'],stats,'两版历史诊断全量映射，引用不等于入榜。SEC同申报号财务概念仅作定位，不能以匹配自动改单位或扩容。仅PROF 2024年度两个美元原值另有直接金额证据。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()


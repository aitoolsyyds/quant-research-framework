"""Exact USD observations only. Never force a duration match or infer units from scale."""
from datetime import date
from decimal import Decimal
from collections import defaultdict
from zipfile import ZipFile
import json
from study_v31 import M,Path,PINS,read,check,study,pin
from diagnostic_v31 import source
from nov_clock_v31 import sec_archive,SNAP

CLOCK=M/'V3.1研究输入/f0852673269be689/十一月末原报可用时点.json'
PINS.update({CLOCK:'7cf6e23bf15627c07a45c78b28a7476b9c26419d3da6e67bee15d84f18af5dc4',
             Path(__file__).with_name('nov_clock_v31.py'):'f0852673269be689e08bbfa655aaa757eee276c08c797965300421b28e7c1d4f'})


def inspect(facts,item,row):
    annual=row['dimension']=='ARY'
    expected_fp='FY' if row['expected']=='10-K' else row['fiscalperiod'][-2:]
    hit=set()
    for fact in facts.get(item,{}).get('units',{}).get('USD',[]):
        if not (fact.get('accn')==row['accession'] and fact['end']==row['reportperiod']
           and fact['form']==row['expected'] and fact['filed']==row['file_day']
           and str(fact.get('fy'))==row['fiscalperiod'][:4] and fact.get('fp')==expected_fp):
            continue
        if item=='Assets':
            if fact.get('start'):
                continue
        else:
            if not fact.get('start'):
                continue
            days=(date.fromisoformat(fact['end'])-date.fromisoformat(fact['start'])).days+1
            if not ((350<=days<=380) if annual else (80<=days<=100)):
                continue
        hit.add((fact.get('start',''),Decimal(fact['val'])))
    return sorted(hit)


def compare(v,found):
    if v is None or not v.strip():
        return 'SOURCE_BLANK'
    if not found:
        return 'NO_DIRECT_CONCEPT'
    if len(found)!=1:
        return 'MULTIPLE_CONTEXTS'
    return 'EQUAL' if Decimal(v)==found[0][1] else 'DIFFERENT'


def prepare(db):
    q=db.execute
    source(db,CLOCK,'月末财报时点明细','legs')
    source(db,CLOCK,'月末财报分支','branches')
    files=read(CLOCK)['pins']
    p,=[Path(k) for k in files if k.endswith('/fundamentals.parquet')]
    db.read_parquet(pin(p,files[str(p)])).create_view('fundamentals')
    facts_path,received=sec_archive('companyfacts.zip')
    q("""create temp table chosen as select l.*,f.assets,f.gp,f.revenue,f.cor
      from legs l join branches b using(sid,dimension)
      join fundamentals f on f.ticker=l.ticker and f.dimension=l.dimension
       and f.reportperiod=l.reportperiod and f.fiscalperiod=l.fiscalperiod and f.date=l.file_day
       and f.lastupdated=l.lastupdated where b.result='CLOCK_LINK'""")
    check(q("""select count(*),count(distinct (sid,dimension,slot)),count(distinct sid),
        countif(currency='USD' and clocks_match and accepted::timestamptz<=?::timestamptz)
        from chosen""",[received]).fetchall()==[(9915,9915,2158,9915)],'source binding')
    data=defaultdict(list)
    sql=q('select * from chosen order by cik,sid,dimension,slot')
    names=[c[0] for c in sql.description]
    for row in sql.fetchall():
        rec=dict(zip(names,row))
        data[rec['cik']].append(rec)
    rows=[]
    with ZipFile(facts_path) as z:
        for cik,records in data.items():
            name=f'CIK{cik:010}.json'
            exists=name in z.NameToInfo
            facts={}
            id_state='FILE_MISSING'
            if exists:
                d=json.loads(z.read(name),parse_float=Decimal)
                id_state=('CIK_MISSING' if not d.get('cik') else
                          'CIK_CONFLICT' if int(d['cik'])!=cik else 'CIK_MATCH')
                if id_state=='CIK_MATCH':
                    facts=d['facts'].get('us-gaap',{})
            for r in records:
                asset=inspect(facts,'Assets',r)
                gross=inspect(facts,'GrossProfit',r)
                fmt=lambda seq:[day+'|'+str(value) for day,value in seq]
                rows.append([r['sid'],r['dimension'],r['slot'],exists,id_state,fmt(asset),fmt(gross),
                             compare(r['assets'],asset),compare(r['gp'],gross)])
    q("""create temp table matched(sid varchar,dimension varchar,slot bigint,issuer_present boolean,
         id_state varchar,sec_assets varchar[],sec_gp varchar[],asset_status varchar,gp_status varchar)""")
    db.executemany('insert into matched values (?,?,?,?,?,?,?,?,?)',rows)
    q("""create temp table detail as select c.sid,c.ticker,c.cik,c.dimension,c.slot,c.reportperiod,c.fiscalperiod,
          c.file_day,c.expected,c.accession,c.accepted,c.lastupdated,c.currency,c.assets,c.gp,
          m.* exclude(sid,dimension,slot),?::timestamptz facts_received, 'C' research_grade,false qualified
          from chosen c join matched m using(sid,dimension,slot)""",[received])
    q("""create temp table coverage as select b.sid,b.ticker,b.dimension,b.result,
       count(d.slot) compared,countif(asset_status='EQUAL' and slot=1) end_asset_equal,
       countif(gp_status='EQUAL') direct_gp_equal,countif(asset_status='DIFFERENT' or gp_status='DIFFERENT') differences,
       false qualified from branches b left join detail d using(sid,dimension) group by 1,2,3,4""")
    check(q('select count(*),sum(compared) from coverage').fetchall()==[(5294,9915)],'left join')
    stats=[list(r) for r in q("""select dimension,count(*),sum(compared),sum(end_asset_equal),
       countif(direct_gp_equal=compared and compared>0 and end_asset_equal=1),sum(differences)
       from coverage group by 1 order by 1""").fetchall()]
    return dict(columns=['branch','pool','legs','end_assets_equal','all_direct_gp_and_end_assets_equal','legs_to_review'],
        coverage=stats,issuer_count=len(data),received=received,
        identity=[list(r) for r in q('select id_state,count(distinct cik),count(*) from detail group by 1 order by 1').fetchall()],
        details=[list(r) for r in q("""select dimension,asset_status,gp_status,count(*) from detail
          group by 1,2,3 order by 1,2,3""").fetchall()],corrections=0),[
        ('十一月末SEC金额对照','detail','sid,dimension,slot'),('十一月末SEC金额覆盖','coverage','sid,dimension')]


if __name__=='__main__':
    study(__file__,'十一月末原报金额直核','同主体同申报同财年同期间，资产时点及毛利直接标签。年350至380日、季80至100日只筛上下文。未推导第四季，未复算收入成本或汇率，差异待查，禁止据此改值。',prepare,'03')

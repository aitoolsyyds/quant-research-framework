"""Validate source-specific currency and exact period amounts. Do not authorize converted fields."""
from receipt_selected_v321 import HERE,REPORT0,WATCH
from receipt_inputs_v321 import *
from verify_receipt_bounds_v321 import PROOF,DEST
from history_direct_ary_v321 import RAW_INDEX,ANNUAL
from review_amounts import clean
from zipfile import ZipFile
import csv
from collections import Counter
from fractions import Fraction
CODE=Path(__file__).resolve()
OUT=HERE/('年报复验-'+sha(CODE)[:12])
REL='1628808/000141057825000300/prof-20241231x10k.htm'
ACC='0001410578-25-000300'
def prof(pins):
    f=O/'01_原始数据源/SEC/原始申报文件'/REL
    bind(f,'8fb2147b5cbac8578849175eb00f4a89af233364b30fd5c5250316163f4f5a08',pins)
    receipt=Path(str(f)+'.json')
    pins[str(receipt)]=sha(receipt)
    check(read(receipt)['sha256']==sha(f) and read(receipt)['url']=='https://www.sec.gov/Archives/edgar/data/'+REL,'receipt')
    text=clean(f.read_text(encoding='utf-8',errors='replace'))
    phrases=[('Consolidated Balance Sheet As at','Total assets 70,234 43,956'),
        ('Consolidated Statements of Operations and Comprehensive Loss For the year ended','Gross profit 7,037 4,312')]
    evidence={}
    for name,match in phrases:
        title=name+' December 31, 2024 and 2023 In USD (000s) 2024 2023'
        check(text.count(title)==1 and match in text.split(title,1)[1][:1100],'line and display scale')
        evidence[name]=[title,match]
    manifest=ANNUAL/'年报补证.json'
    bind(manifest,'b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73',pins)
    z,=[Path(p) for p in read(manifest)['inputs'] if p.endswith('companyfacts.zip')]
    bind(z,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    with ZipFile(z) as reader:issuer=json.loads(reader.read('CIK0001628808.json'))
    check(int(issuer['cik'])==1628808,'issuer')
    for tag,amount,start in [('GrossProfit',7037,'2024-01-01'),('Assets',70234,None)]:
        found=[[u,x['val'],x.get('start')] for u,t in issuer['facts']['us-gaap'][tag]['units'].items() for x in t
           if x['accn']==ACC and x['end']=='2024-12-31' and x['form']=='10-K' and x['filed']=='2025-03-07']
        check(found==[['USD',amount*1000,start]],tag)
        evidence[tag]=found
    return dict(evidence=evidence,source=read(receipt)['url'],accession=ACC,unit='USD',vendor_master='CAD',
           scope='仅此年报原始两项，按原件美元口径。保留主档冲突；不得把交易币种套入财报，不采用供应商换算额。')
def independent(db,pins):
    bind(REPORT0,'488f8158d352ca261197257a89fd6f3820caccc45923daae4d67c8e64d9bebe3',pins)
    bind(PROOF,'81720c17d537354028d3110f418b0dc034ecede6d1479e2ae889973ba36e81e4',pins)
    for r in REPORT0,PROOF:
        for n,h in read(r)['files'].items():bind(r.parent/n,h,pins)
    db.read_parquet(str(HERE/'年报逐次.parquet')).create_view('points')
    q=db.execute
    check(q("""select count(*),count(distinct accession),countif(g_rank<=20),count(eq_rank)
      from points where old_check<>'SAME' or new_check<>'SAME'""").fetchone()==(6,1,0,0),'exception scope')
    check(q("""select distinct accession,cik,gp,assets,reportperiod,file_day from points
      where old_check<>'SAME' or new_check<>'SAME'""").fetchall()==[(ACC,'0001628808','7037000','70234000','2024-12-31','2025-03-07')],'exception')
    n=Counter()
    receipt_time=datetime.fromisoformat(read(REPORT0)['times']['old_fundamentals'])
    for version in ['old','new']:
        raw=q("select sid,cik,file_day,reportperiod,gp,assets,currency,zip_row from read_parquet(?) where dimension='ARY' and sid is not null",
           [str(DEST/(version+'.parquet'))]).fetchall()
        data={(s,c,d,p):(int(g) if g else None,int(a) if a else None,u,i) for s,c,d,p,g,a,u,i in raw}
        check(len(data)==len(raw),'key')
        r=q(f"""select branch,sid,cik,file_day,reportperiod,gp,assets,accession,{version}_row,observed_by_cutoff,
                 cutoff,g_rank,eq_rank from points""")
        for b,s,c,d,p,g,a,acc,i,early,t,rg,re in r.fetchall():
            check(data[(s,c,d,p)]==(int(g),int(a),'CAD' if acc==ACC else 'USD',i),'raw')
            check(early==(b=='07T') and early==(t>=receipt_time),'cutoff')
            n[b+'_'+version]+=1
    check(dict(n)=={'07T_old':746,'07T_new':746,'HISTORY_old':89716,'HISTORY_new':89716},'all')
    return dict(n)
def exposure(db,pins,tmp):
    q=db.execute
    bind(RAW_INDEX,'7838568f002e859f047e59fd60616722ac030bdc5c080d8f223b3442729fcaa8',pins)
    meta=read(RAW_INDEX)['pins']['财报版本']
    db.read_parquet(bind(Path(meta['path']),meta['sha256'],pins)).create_view('versions0')
    q("""create temp table alerts as select v.security_id,v.ticker,v.ordinal,v.dimension,v.reportperiod,v.date,
        v.currency legacy_currency,o.currency first_master,n.currency second_master,o.cik first_cik,n.cik second_cik
        from versions0 v left join old_id o on v.security_id=o.sid left join new_id n on v.security_id=n.sid
        where v.currency is distinct from o.currency or v.currency is distinct from n.currency""")
    q("""copy (select *,case when first_master is null or second_master is null then 'MASTER_GAP'
           else 'CHECK_ORIGINAL_CURRENCY' end reason from alerts order by security_id,ordinal)
           to ? (format parquet,compression zstd)""",[str(tmp/'币种复核范围.parquet')])
    amounts=q("""select dimension,count(*),count(distinct security_id),countif(first_master is null or second_master is null),
       countif(first_master<>legacy_currency or second_master<>legacy_currency) from alerts group by 1 order by 1""").fetchall()
    csvfile(tmp/'币种范围.csv',['维度 待核行 涉及永久号 主档缺失 至少一期币种不同'.split(),*amounts])
    check(q("select count(*) from versions0").fetchone()==(327788,),'population')
    return [list(v) for v in amounts]
def run():
    guard(HERE,3<<30)
    with connect() as db,TemporaryDirectory(dir=HERE) as t:
        tmp=Path(t)/'stage'
        tmp.mkdir()
        pins,times=archive(db)
        db.fetchall()
        evidence=prof(pins)
        write(tmp/'PROF原报核对.json',evidence)
        stats=independent(db,pins)
        stats['review']=exposure(db,pins,tmp)
        save(tmp,OUT,CODE,pins,times,stats,'原始金额按永久编号、CIK、实际报告期和申报日逐次比对。仅PROF 2024年度原件可解释6条使用中的主档币种冲突，其他同类记录不得推定正确。未使用任何换算字段。金额与分母没有改变。')
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()


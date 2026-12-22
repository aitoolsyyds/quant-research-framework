"""SEC per-share facts. Filing period and payment are not ex-date evidence."""
from distributions import *
import csv,zipfile,json,re,os
from decimal import Decimal
source=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/raw/companyfacts.zip')
tags=['CommonStockDividendsPerShareDeclared','CommonStockDividendsPerShareCashPaid']
fields='cik taxonomy tag unit period_start period_end amount accession filed form'.split()
def extract():
    guard(Q,3*10**9)
    digest=read(Path(str(source)+'.meta.json'))['sha256']
    check(sha(source)==digest,'archive drift')
    tmp=Q/'sec_dps_v2.partial.csv'
    issues={}
    n=0
    with zipfile.ZipFile(source) as z,tmp.open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow(fields)
        files=[k for k in z.namelist() if re.fullmatch(r'CIK\d{10}\.json',k)]
        check(len(files)==len(set(files)) and files,'members')
        for i,k in enumerate(files):
            if i%5000==0:
                guard(tmp)
                print(i,len(files),n,flush=True)
            b=z.read(k)
            if not any(t.encode() in b for t in tags):continue
            doc=json.loads(b,parse_float=Decimal)
            cik=k[3:13]
            if doc.get('cik') is None or int(doc['cik'])!=int(cik):
                issues[cik]=dict(member=k,embedded_cik=doc.get('cik'),name=doc.get('entityName'),state='HOLD')

            for tag in tags:
                for unit,rows in doc['facts'].get('us-gaap',{}).get(tag,{}).get('units',{}).items():
                    for x in rows:
                        w.writerow([cik,'us-gaap',tag,unit,x.get('start'),x['end'],x['val'],x['accn'],x['filed'],x['form']])
                        n+=1
        f.flush();os.fsync(f.fileno())
    dest=Q/'sec_dps.parquet'
    part=dest.with_suffix('.part')
    with connect() as d:
        q=d.execute
        q(f"create temp table facts as select * from read_csv('{tmp}',header=true,all_varchar=true)")
        check(q('select count(*) from facts').fetchone()[0]==n,'rows')
        q(f"copy facts to '{part}' (format parquet,compression zstd)")
        for a,b in [('facts',f"read_parquet('{part}')"),(f"read_parquet('{part}')",'facts')]:
            check(not q(f'select * from {a} except all select * from {b}').fetchone(),'roundtrip')
        coverage=q('select tag,unit,count(*),count(distinct cik) from facts group by all').fetchall()
    guard(dest)
    part.replace(dest)
    write(Q/'sec_dps.json',dict(at=now(),source=str(source.resolve()),source_sha=digest,file=str(dest),sha256=sha(dest),members=len(files),facts=n,coverage=coverage,identity_hold=issues))
    print(coverage,len(issues),flush=True)
    tmp.unlink()
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):extract()

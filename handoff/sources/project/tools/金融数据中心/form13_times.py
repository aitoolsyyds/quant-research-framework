"""Index the offline EDGAR archive by manager. Keep every filing and its actual position."""
import csv
import json
from pathlib import Path
import re
import tempfile
import zipfile

from center import O,M,V,check,read,sha,guard,external_output_lock
from evidence import save_new
from form13_match import verify_master
from governance import WORK,PLAN,RULE
from normalize import connect
from split_filings import archive

SCRIPT=Path(__file__)
OUT=WORK/'机构申报接收'/sha(SCRIPT)[:16]
FIELDS=['accessionNumber','form','filingDate','reportDate','acceptanceDateTime','primaryDocument','fileNumber']
HEAD=['investorid','cik','member','ordinal',*FIELDS]
FORMS=['13F-HR','13F-HR/A','13F-NT','13F-NT/A']

def extract(z,cik,name,writer):
    base='CIK'+cik+'.json'
    if base not in z.NameToInfo:
        return dict(rows=0,missing=[base],files=[])
    obj=json.loads(z.read(base))
    check(int(obj['cik'])==int(cik),'wrong issuer')
    filings=obj['filings']
    extra=[v['name'] for v in filings['files']]
    check(len(set(extra))==len(extra) and base not in extra,'duplicate history file')
    missing=[]
    sources=[]
    count=0
    for key in [base,*extra]:
        check(key==base or re.fullmatch('CIK'+cik+r'-submissions-\d+\.json',key),'history name '+key)
        if key not in z.NameToInfo:
            missing.append(key)
            continue
        batch=filings['recent'] if key==base else json.loads(z.read(key))
        n=len(batch['form'])
        check(all(len(batch[col])==n for col in FIELDS),'EDGAR columns')
        rows=0
        for k,kind in enumerate(batch['form']):
            if kind in FORMS:
                writer.writerow([name,cik,key,str(k)]+[batch[c][k] for c in FIELDS])
                rows+=1
        sources.append([key,n,rows,z.getinfo(key).CRC])
        count+=rows
    return dict(rows=count,missing=missing,files=sources)

def verify_package():
    p=Path(str(archive)+'.meta.json')
    meta=read(p)
    check(archive.stat().st_dev==O.stat().st_dev and meta['url']=='https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip'
          and meta['http_status']==200 and archive.stat().st_size==meta['bytes'] and sha(archive)==meta['sha256'],'submissions source')
    return dict(digest=meta['sha256'],path=str(archive.resolve()),meta=sha(p),acquired=meta['downloaded_at_utc'])

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,zipfile.ZipFile(archive) as z:
        master=verify_master(db)
        people=db.execute('select cik,investorid from managers order by cik').fetchall()
        check(len(z.NameToInfo)==len(z.filelist),'duplicate zip members')
        policy=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
            master=master,source=verify_package(),columns=HEAD,forms=FORMS,scope='仅 D002 申报管理人。全部历史包和修订，原始日期字符串。无供应商首次可见时间时不得代填。'))
        result={}
        total=0
        gaps=0
        for index in range(0,len(people),500):
            batch=people[index:index+500]
            final=OUT/batch[0][0]
            if not final.exists():
                guard(OUT,2<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as td:
                    folder=Path(td)
                    src=folder/'batch.csv'
                    data=folder/'申报.parquet'
                    with src.open('x',encoding='utf-8',newline='') as handle:
                        writer=csv.writer(handle)
                        writer.writerow(HEAD)
                        records={c:extract(z,c,p,writer) for c,p in batch}
                    cols=','.join("'"+c+"':'VARCHAR'" for c in HEAD)
                    db.execute("""copy (select * from read_csv(?,header=true,delim=',',quote='"',escape='"',
                       auto_detect=false,strict_mode=true,nullstr='__NO_NULL_712__',columns={"""+cols+
                       """})) to ? (format parquet,compression zstd)""",[str(src),str(data)])
                    # Compare every raw field again after writing. Preserve duplicate accessions.
                    with src.open(encoding='utf-8',newline='') as handle:
                        reader=csv.reader(handle,strict=True)
                        check(next(reader)==HEAD and sorted(tuple(x) for x in reader)==sorted(db.execute(
                            'select * from read_parquet(?)',[str(data)]).fetchall()),'raw row readback')
                    src.unlink()
                    save_new(folder/'分片.json',dict(policy=policy,digest=sha(data),people=records))
                    folder.rename(final)
            ref=final/'分片.json'
            r=read(ref)
            check(r['policy']==policy and set(r['people'])=={c for c,p in batch} and
                  sha(final/'申报.parquet')==r['digest'],'EDGAR readback')
            result[final.name]=sha(ref)
            total+=sum(x['rows'] for x in r['people'].values())
            gaps+=sum(bool(x['missing']) for x in r['people'].values())
            print(index+len(batch),total,gaps,flush=True)
        check(verify_package()==read(OUT/'范围.json')['source'] and sha(SCRIPT)==read(OUT/'范围.json')['program'],'EDGAR drift')
        save_new(OUT/'全量管理人索引.json',dict(policy=policy,parts=result,people=len(people),filings=total,incomplete_managers=gaps))

if __name__=='__main__':
    with external_output_lock(M/'机构申报接收.lock'):
        run()

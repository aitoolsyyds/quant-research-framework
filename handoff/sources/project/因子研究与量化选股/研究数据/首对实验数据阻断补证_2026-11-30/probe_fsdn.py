"""Two bounded official format probes; no bulk expansion or old-tree writes."""
import csv,hashlib,io,json,shutil,time,zipfile
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
import requests
ROOT=Path(__file__).resolve().parent
PLAN=[('2025_12_notes.zip','https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/2025_12_notes.zip'),
      ('2010q1_notes_1.zip','https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/2010q1_notes_1.zip')]
IDENTITY={'TradingSymbol','SecurityExchangeName','Security12bTitle','SecurityClassTitle','EntityCentralIndexKey','EntityRegistrantName','EntityCommonStockSharesOutstanding'}

def acquire(name,url):
    p=ROOT/'raw'/name;ledger=ROOT/'requests.jsonl'
    old=[json.loads(x) for x in ledger.read_text().splitlines()] if ledger.exists() else []
    for r in old:
        if r['name']==name:return r
    row=dict(name=name,url=url,requested_at_utc=datetime.now(timezone.utc).isoformat(),disk_free_before=shutil.disk_usage(ROOT).free)
    try:
        cap=128*1024*1024
        if row['disk_free_before']<2*1024**3:raise ValueError('disk reserve2GB')
        h=hashlib.sha256();n=0;part=p.with_suffix(p.suffix+'.partial')
        with requests.get(url,headers={'User-Agent':'QuantResearch format-validation/1.0 contact contact.invalid'},stream=True,timeout=(15,45)) as response:
            response.raise_for_status();row['response_headers']=dict(response.headers)
            if int(response.headers.get('Content-Length',0))>cap:raise ValueError('128MB bounded probe cap')
            with part.open('wb') as f:
                for chunk in response.iter_content(1024*1024):
                    n+=len(chunk)
                    if n>cap:raise ValueError('128MB bounded probe cap')
                    h.update(chunk);f.write(chunk)
        part.replace(p)
        row.update(status='downloaded',bytes=n,sha256=h.hexdigest(),path=str(p.resolve()),completed_at_utc=datetime.now(timezone.utc).isoformat())
    except Exception as e:row.update(status='failed',error=repr(e))
    with ledger.open('a') as f:f.write(json.dumps(row,ensure_ascii=False)+'\n')
    print(name,row['status'],row.get('bytes',row.get('error')),flush=True);time.sleep(.6)
    return row

def inspect(row):
    if row['status']!='downloaded':return row
    p=Path(row['path']);result=dict(source=row,members=[],tables={},identity_hits=[],action_tag_counts={})
    with zipfile.ZipFile(p) as z:
        result['member_count']=len(z.infolist());result['uncompressed_bytes']=sum(x.file_size for x in z.infolist())
        result['members']=[dict(name=x.filename,uncompressed=x.file_size,compressed=x.compress_size) for x in z.infolist()]
        if result['uncompressed_bytes']>3*1024**3:
            result['read_status']='UNCOMPRESSED_CAP3GB_STOP';return result
        result['bad_crc_member']=z.testzip()
        assert result['bad_crc_member'] is None
        csv.field_size_limit(128*1024*1024)
        for name in z.namelist():
            if not name.endswith(('.tsv','.txt')):continue
            tags=Counter();action=Counter();count=0;sample=[]
            with z.open(name) as f:
                rd=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'),delimiter='\t')
                for r in rd:
                    count+=1;tag=r.get('tag','');tags[tag]+=1
                    if tag in IDENTITY:
                        if len(result['identity_hits'])<100:result['identity_hits'].append(dict(table=name,row=r))
                    if any(s in tag.lower() for s in ['stocksplit','dividend','cashflow','assets']):action[tag]+=1
                    if len(sample)<2:sample.append({k:(v[:180] if isinstance(v,str) else v) for k,v in r.items()})
                fields=rd.fieldnames
            result['tables'][name]=dict(rows=count,fields=fields,identity_tag_counts={t:tags[t] for t in IDENTITY if tags[t]},action_tag_counts=dict(action),sample=sample)
        result['read_status']='COMPLETE_STREAM_TABLE_SCAN_NO_EXTRACTION'
    return result

def main():
    results=[]
    for name,url in PLAN:
        result=inspect(acquire(name,url));results.append(result)
        (ROOT/'derived'/('fsdn_'+name+'.json')).write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
        print(name,result.get('read_status'),{k:v['rows'] for k,v in result.get('tables',{}).items()},flush=True)
    (ROOT/'derived/fsdn_probe_summary.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')

if __name__=='__main__':main()

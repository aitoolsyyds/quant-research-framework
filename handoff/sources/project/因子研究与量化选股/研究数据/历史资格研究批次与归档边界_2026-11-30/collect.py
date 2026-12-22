"""Bounded official filing requests for the named cases; old snapshots read only."""
import hashlib,json,time
from pathlib import Path
from datetime import datetime,timezone
import requests

ROOT=Path(__file__).resolve().parent
OLD=ROOT.parent/'纳斯达克免费数据获取_2026-11-30'
UA='QuantResearch identity-segment-audit/1.0 contact contact.invalid'

def fetch(label,url,cap=20000000):
    path=ROOT/'raw'/label
    ledger=ROOT/'requests.jsonl'
    if ledger.exists():
        for line in ledger.read_text().splitlines():
            r=json.loads(line)
            if r['label']==label:return r
    row=dict(label=label,url=url,requested_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        with requests.get(url,headers={'User-Agent':UA},stream=True,timeout=(20,60)) as r:
            r.raise_for_status();body=bytearray()
            for chunk in r.iter_content(1024*1024):
                body.extend(chunk)
                if len(body)>cap:raise ValueError('bounded response cap')
            path.write_bytes(body)
            row.update(status='downloaded',path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest(),headers=dict(r.headers))
    except Exception as e:row.update(status='failed',error=repr(e))
    with ledger.open('a') as f:f.write(json.dumps(row,ensure_ascii=False)+'\n')
    print(label,row['status'],row.get('bytes',row.get('error')),flush=True);time.sleep(.6)
    return row

def run():
    for filing in json.loads((ROOT/'derived/bounded_filing_plan.json').read_text()):
        acc=filing['accessionNumber']
        url=f"https://www.sec.gov/Archives/edgar/data/{filing['cik']}/{acc.replace('-','')}/{filing['primaryDocument']}"
        fetch(filing['symbol']+'_'+acc+'.html',url)

if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--plan',type=Path,help='Explicit bounded label/url plan; ledger attempts are not silently retried')
    args=parser.parse_args()
    if args.plan:
        for request in json.loads(args.plan.read_text()):fetch(request['label'],request['url'])
    else:run()

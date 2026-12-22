"""Two issuer historical dividend pages for label inputs;no price re-download."""
import hashlib,json,time
from datetime import datetime,timezone
from pathlib import Path
import requests
ROOT=Path(__file__).resolve().parent
PLAN=[('AAPL_dividend_history.html','https://investor.apple.com/dividend-history/'),
      ('MSFT_dividend_history.html','https://www.microsoft.com/en-us/Investor/dividends-and-stock-history')]

def main():
    ledger=ROOT/'requests.jsonl'
    seen={r['name'] for r in map(json.loads,ledger.read_text().splitlines())}
    for name,url in PLAN:
        if name in seen:continue
        row=dict(name=name,url=url,requested_at_utc=datetime.now(timezone.utc).isoformat())
        try:
            with requests.get(url,headers={'User-Agent':'QuantResearch source-verification/1.0 contact contact.invalid'},stream=True,timeout=(15,45)) as r:
                r.raise_for_status();body=bytearray()
                for chunk in r.iter_content(1024*1024):
                    body.extend(chunk)
                    if len(body)>8*1024*1024:raise ValueError('8MB page cap')
                p=ROOT/'raw'/name;p.write_bytes(body)
                row.update(status='downloaded',bytes=len(body),sha256=hashlib.sha256(body).hexdigest(),path=str(p.resolve()),headers=dict(r.headers))
        except Exception as e:row.update(status='failed',error=repr(e))
        with ledger.open('a') as f:f.write(json.dumps(row,ensure_ascii=False)+'\n')
        print(name,row['status'],row.get('bytes',row.get('error')),flush=True);time.sleep(.6)

if __name__=='__main__':main()

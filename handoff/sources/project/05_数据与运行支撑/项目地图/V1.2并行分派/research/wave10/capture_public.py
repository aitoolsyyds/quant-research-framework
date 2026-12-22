"""Freeze four public issuer releases and four narrow regular-hours daily chart queries."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent


def urls():
    sources = json.loads((HERE/'sources.json').read_text())
    for key, document in sources['documents'].items():
        yield key + '.pdf', document['issuer_pdf']
    for key,symbol,start,end in (
        ('c_q2_daily','C','2024-07-12','2024-07-13'),
        ('c_q3_daily','C','2024-10-14','2024-10-17'),
        ('jpm_daily','JPM','2024-10-15','2024-10-16'),
        ('c_q4_daily','C','2025-01-14','2025-01-16'),
    ):
        p1,p2 = (int(datetime.fromisoformat(day+'T00:00:00Z').timestamp()) for day in (start,end))
        yield key + '.json', f'https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?' + urlencode(
            dict(period1=p1,period2=p2,interval='1d',includePrePost='false'))


def fetch(job):
    name,url = job
    with urlopen(Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=20) as res:
        body = res.read(7_000_000)
        receipt = dict(url=url,status=res.status,response_date=res.headers.get('Date'),
                       bytes=len(body),sha256=sha256(body).hexdigest())
    if name.endswith('.pdf') and (not body.startswith(b'%PDF') or b'%%EOF' not in body[-2000:]):
        raise ValueError(f'Incomplete PDF for {name}')
    if name.endswith('.json') and not json.loads(body)['chart']['result']:
        raise ValueError(f'Missing chart for {name}')
    return name,body,receipt


def now():
    return datetime.now(timezone.utc).isoformat().replace('+00:00','Z')


def main():
    name, = sys.argv[1:]
    if Path(name).name != name or name in ('.','..'):
        raise ValueError('Use a new directory name inside wave10')
    begin = now()
    with ThreadPoolExecutor(max_workers=4) as pool:
        received = list(pool.map(fetch,urls()))
    directory = HERE/name
    directory.mkdir()
    files = {}
    for file,body,receipt in received:
        (directory/file).write_bytes(body)
        files[file]=receipt
    (directory/'manifest.json').write_text(json.dumps(dict(started_at=begin,captured_at=now(),files=files),indent=2)+'\n')
    print(f'Frozen {len(files)} public source files')


if __name__ == '__main__':
    main()

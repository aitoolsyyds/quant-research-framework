"""Check public opening chart coverage for the sample, without credentials."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

AUCTION = 'https://www.nyse.com/api/auction-charts?'
CHART = 'https://query1.finance.yahoo.com/v8/finance/chart/C?'


def queries():
    for day in ('10-16-2024','01-15-2025','12-04-2026'):
        yield 'nyse_'+day, AUCTION+urlencode(dict(symbol='C',tradeDate=day,auctionType='OPENING'))
    start,end = (int(datetime.fromisoformat(x).timestamp()) for x in
                 ('2024-10-16T13:29:00Z','2024-10-16T13:32:00Z'))
    yield 'yahoo_minute_2024-10-16', CHART+urlencode(dict(period1=start,period2=end,
                                                        interval='1m',includePrePost='false'))


def read(item):
    name,url = item
    try:
        response = urlopen(Request(url,headers={'User-Agent':'Mozilla/5.0','Accept':'application/json'}),timeout=12)
    except HTTPError as error:
        response = error
    with response:
        raw = response.read()
        p = json.loads(raw)
        return name, dict(url=url,status=response.status,body_sha256=sha256(raw).hexdigest(),payload=p)


if __name__=='__main__':
    with ThreadPoolExecutor(max_workers=4) as pool:
        received = dict(pool.map(read,queries()))
    print(json.dumps(dict(captured_at_utc=datetime.now(timezone.utc).isoformat(),requests=received),indent=2))

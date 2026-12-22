"""Read only public historical endpoints and freeze their two-date responses."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DAYS = ('2024-11-25', '2024-12-11')
AUCTION = 'https://www.nyse.com/api/auction-charts?'
CHART = 'https://query1.finance.yahoo.com/v8/finance/chart/M?'


def epoch(day):
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp())


def archive_queries():
    # The recent NYSE record tests the same route and symbol independently of the gaps.
    for day in (*DAYS, '2026-12-04'):
        params = dict(symbol='M', tradeDate=datetime.fromisoformat(day).strftime('%m-%d-%Y'),
                      auctionType='OPENING')
        yield f'nyse_opening_{day}', AUCTION + urlencode(params)
    for day, period_start in zip(DAYS, ('2024-11-22', '2024-12-10'), strict=True):
        end = epoch(day) + 86400
        yield f'yahoo_daily_{day}', CHART + urlencode(dict(period1=epoch(period_start),
                                                           period2=end, interval='1d'))
        for interval in ('1m', '60m'):
            params = dict(period1=epoch(day), period2=end, interval=interval, includePrePost='false')
            yield f'yahoo_{interval}_{day}', CHART + urlencode(params)


def capture(job, directory):
    name, url = job
    request = Request(url, headers={'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json'})
    try:
        response = urlopen(request, timeout=15)
    except HTTPError as error:
        response = error
    with response:
        body = response.read()
        status = response.status
        response_date = response.headers.get('Date')
    json.loads(body)
    filename = name + '.json'
    with (directory / filename).open('xb') as output:
        output.write(body)
    return name, dict(url=url, status=status, response_date=response_date, file=filename,
                      sha256=sha256(body).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output_dir')
    name = parser.parse_args().output_dir
    if Path(name).name != name or name in {'.', '..'}:
        parser.error('output_dir must be a new directory name within wave6')
    output = Path(__file__).resolve().parent / name
    output.mkdir()
    started = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(max_workers=5) as pool:
        requests = dict(pool.map(lambda job: capture(job, output), archive_queries()))
    manifest = dict(captured_from_utc=started,
                    captured_through_utc=datetime.now(timezone.utc).isoformat(), requests=requests)
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(f'Captured {len(requests)} public responses in {output.name}')


if __name__ == '__main__':
    main()

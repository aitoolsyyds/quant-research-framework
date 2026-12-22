"""Freeze directly received publisher, SEC and chart facts for the NVDA event."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
from html import unescape
import json
from pathlib import Path
import re
from urllib.request import Request, urlopen
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
SOURCES = json.loads((HERE / 'public_observations.json').read_text())
CHART = 'https://query1.finance.yahoo.com/v8/finance/chart/NVDA?'
SEC = 'https://data.sec.gov/submissions/CIK0001045810.json'


def request_urls():
    def chart(start, end, interval):
        params = dict(period1=int(datetime.fromisoformat(start).timestamp()),
                      period2=int(datetime.fromisoformat(end).timestamp()),
                      interval=interval, includePrePost='false')
        return CHART + urlencode(params)
    return {
        'sec': SEC, 'issuer': SOURCES['announcement']['issuer_source'],
        'preview': SOURCES['preview']['source'], 'adjusted_preview': SOURCES['adjusted_preview']['source'],
        'yahoo_daily': chart('2026-11-17T00:00:00Z','2026-11-19T00:00:00Z','1d'),
        'yahoo_open_minutes': chart('2026-11-18T14:29:00Z','2026-11-18T14:36:00Z','1m'),
    }


def extract(name, raw):
    if name.startswith('yahoo_'):
        return json.loads(raw, parse_float=str)
    if name == 'sec':
        obj = json.loads(raw)
        recent = obj['filings']['recent']
        matches = [i for i,k in enumerate(recent['accessionNumber'])
                   if k == SOURCES['announcement']['accession']]
        row, = matches
        return {**{k: obj[k] for k in ('cik','name','tickers','exchanges')},
                'filing': {k: recent[k][row] for k in
                           ('accessionNumber','acceptanceDateTime','primaryDocument','form','reportDate')}}
    html = raw.decode()
    words = ' '.join(unescape(re.sub(r'<[^>]+>', ' ', html)).split())
    if name == 'adjusted_preview':
        published, = set(re.findall(r'"datePublished":"([^"]+)"', html))
        modified, = set(re.findall(r'"dateModified":"([^"]+)"', html))
        eps, = set(re.findall(r'adjusted earnings per share are projected at \$(\d+\.\d+)', words, re.I))
        if 'Alan Long' not in words or 'Nov 17, 2026 7:02 AM' not in words:
            raise ValueError('Adjusted preview identity/date markers missing')
        return dict(published_at=published, modified_at=modified, adjusted_eps_usd=eps, author='Alan Long')
    if name == 'preview':
        date, = set(re.findall(r'article:modified_time" content="(2026-11-11)"', html))
        eps, = re.findall(r'EPS is expected to skyrocket 90% year-on-year to US\$(2\.47)', words)
        revenue, = re.findall(r'90\.9% year-on-year to US\$(108\.84) billion', words)
        if '11.11.2026' not in words or 'Kelvin Wong' not in words:
            raise ValueError('preview identity/date markers missing')
        return dict(displayed_date=date, eps_usd=eps, revenue_usd_bn=revenue, author='Kelvin Wong')
    expected = ['November 17, 2026', 'quarter ended October 25, 2026', '$115.8 billion',
                '$107.6 billion', '$2.70 and $2.68', '74.9 %', '$130.0 billion',
                'between 71.0% and 72.0%', 'not assuming any Data Center compute revenue from China']
    missing = [marker for marker in expected if marker not in words]
    if missing:
        raise ValueError(f'Missing issuer markers: {missing}')
    return dict(verified_markers=expected)


def capture(job):
    name, url = job
    with urlopen(Request(url, headers={'User-Agent':'Mozilla/5.0'}), timeout=12) as response:
        raw = response.read(2_000_000)
        source = dict(url=url, status=response.status, response_date=response.headers.get('Date'),
                      original_sha256=sha256(raw).hexdigest(), original_bytes=len(raw))
    return name, dict(source=source, payload=extract(name, raw))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('name')
    name = parser.parse_args().name
    if Path(name).name != name or name in ('.','..'):
        parser.error('Name a new directory within wave8')
    out = HERE / name
    started = datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
    with ThreadPoolExecutor(max_workers=5) as pool:
        rows = dict(pool.map(capture, request_urls().items()))
    out.mkdir()
    manifest = dict(started_at_utc=started,
                    captured_at_utc=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'))
    manifest['files'] = {}
    for key,row in rows.items():
        file = out / f'{key}.json'
        raw = (json.dumps(row,ensure_ascii=False,indent=2)+'\n').encode()
        file.write_bytes(raw)
        manifest['files'][file.name] = sha256(raw).hexdigest()
    (out/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(f'Captured {len(rows)} verified public responses')


if __name__ == '__main__':
    main()

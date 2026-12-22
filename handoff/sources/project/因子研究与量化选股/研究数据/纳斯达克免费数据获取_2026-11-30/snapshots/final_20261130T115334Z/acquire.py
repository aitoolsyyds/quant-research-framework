"""Free public acquisition. Run bootstrap, bulk, prices; successful files resume by hash.

One writer per ledger. No paid endpoints or private credentials. Kibot guest is
the vendor's literal public demo account. Source tickers are candidates only.
"""
import argparse
import concurrent.futures
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
import re
from pathlib import Path
import shutil
import threading
import time
import urllib.parse
import zipfile

import requests

ROOT = Path(__file__).resolve().parent
UA = 'QuantResearch public-data-acquisition/1.0 contact contact.invalid'


def now():
    return datetime.now(timezone.utc).isoformat()


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()


def log(ledger, row):
    with (ROOT / (ledger + '.jsonl')).open('a') as f:
        f.write(json.dumps(row, ensure_ascii=False) + '\n')


def network_failure(row):
    return any(x in row.get('error', '') for x in ['Timeout', 'NameResolutionError', 'RemoteDisconnected', 'ConnectionError',
                                                 '502 Server Error','503 Server Error','504 Server Error'])


def fetch(label, url, ledger, max_bytes, session=None):
    dest = ROOT / 'raw' / label
    dest.parent.mkdir(parents=True, exist_ok=True)
    sidecar = dest.with_suffix(dest.suffix + '.meta.json')
    if dest.exists() and sidecar.exists():
        old = json.loads(sidecar.read_text())
        if old.get('sha256') == sha(dest):
            return old
        raise ValueError(f'existing hash mismatch: {dest}')
    rec = dict(path=str(dest), url=url, attempted_at_utc=now())
    part = dest.with_suffix(dest.suffix + '.part')
    client = session or requests.Session()
    try:
        head = client.head(url, headers={'User-Agent': UA, 'Accept-Encoding': 'identity'}, timeout=45, allow_redirects=True)
        head.raise_for_status()
        total = int(head.headers.get('Content-Length', 0))
        if total > max_bytes or shutil.disk_usage(ROOT).free < max(total * 2, 2_000_000_000):
            raise ValueError(f'size/disk guard: total={total}')
        headers = {'User-Agent': UA, 'Accept-Encoding': 'identity'}
        offset = part.stat().st_size if part.exists() else 0
        # Resume only the same upstream version, never splice nightly archives.
        part_meta = part.with_suffix(part.suffix + '.json')
        if offset and dest.suffix=='.zip' and not head.headers.get('Content-Encoding') and head.headers.get('ETag') and part_meta.exists() and json.loads(part_meta.read_text()).get('etag') == head.headers.get('ETag'):
            headers.update(Range=f'bytes={offset}-', **{'If-Range': head.headers.get('ETag', '')})
        else:
            offset = 0
        part_meta.write_text(json.dumps({'etag': head.headers.get('ETag')}))
        with client.get(url, headers=headers, stream=True, timeout=(30, 120)) as r:
            r.raise_for_status()
            if offset and (r.status_code != 206 or not r.headers.get('Content-Range', '').startswith(f'bytes {offset}-')):
                offset = 0
            rec.update(http_status=r.status_code, headers=dict(r.headers), head_headers=dict(head.headers))
            count = offset
            with part.open('ab' if offset else 'wb') as f:
                for b in r.iter_content(1024 * 1024):
                    count += len(b)
                    if count > max_bytes:
                        raise ValueError('response exceeds cap')
                    f.write(b)
            if total and not r.headers.get('Content-Encoding') and count != total:
                raise ValueError(f'length mismatch {count} != {total}')
        part.replace(dest)
        rec.update(status='downloaded', downloaded_at_utc=now(), bytes=dest.stat().st_size, sha256=sha(dest))
        sidecar.write_text(json.dumps(rec, ensure_ascii=False, indent=2))
    except Exception as e:
        rec.update(status='failed', error=repr(e), failed_at_utc=now())
    log(ledger, rec)
    print(label, rec['status'], rec.get('bytes', rec.get('error')), flush=True)
    return rec


def bootstrap():
    urls = {
        'nasdaqlisted.txt': 'https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt',
        'otherlisted.txt': 'https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt',
        'company_tickers_exchange.json': 'https://www.sec.gov/files/company_tickers_exchange.json',
    }
    for label, url in urls.items():
        fetch(label, url, 'bootstrap_manifest', 10_000_000)
        time.sleep(0.5)


def bulk():
    for label, url in [
        ('submissions.zip', 'https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip'),
        ('companyfacts.zip', 'https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip'),
    ]:
        result = fetch(label, url, 'bulk_manifest', 8_000_000_000)
        if result['status'] == 'downloaded':
            with zipfile.ZipFile(result['path']) as z:
                members = z.infolist()
                summary = dict(members=len(members), compressed_bytes=sum(x.compress_size for x in members),
                               uncompressed_bytes=sum(x.file_size for x in members), first_members=z.namelist()[:5])
                (ROOT / 'derived' / (label + '.inventory.json')).write_text(json.dumps(summary, indent=2))
                print(label, summary, flush=True)


def fsds():
    # Official published range checked 2026-11-30: 2009Q1 through 2026Q3.
    for year in range(2009, 2027):
        for quarter in range(1, 5):
            if year == 2026 and quarter > 3:
                continue
            label = f'fsds/{year}q{quarter}.zip'
            url = f'https://www.sec.gov/files/dera/data/financial-statement-data-sets/{year}q{quarter}.zip'
            fetch(label, url, 'fsds_manifest', 400_000_000)
            time.sleep(0.5)


def terminal_events():
    cases = json.loads((ROOT / 'derived/terminal_event_filing_candidates.json').read_text())
    for case in cases:
        for filing in case['filings']:
            if '2.01' not in filing.get('items', ''):
                continue
            acc = filing['accessionNumber']
            url = f"https://www.sec.gov/Archives/edgar/data/{case['cik']}/{acc.replace('-', '')}/{filing['primaryDocument']}"
            fetch(f"terminal/{case['symbol']}_{acc}.html", url, 'terminal_manifest', 20_000_000)
            time.sleep(0.5)


def references():
    names=['F-F_Research_Data_Factors_daily_CSV.zip','F-F_Research_Data_Factors_weekly_CSV.zip',
           'F-F_Research_Data_Factors_CSV.zip','F-F_Research_Data_5_Factors_2x3_daily_CSV.zip',
           'F-F_Research_Data_5_Factors_2x3_CSV.zip','F-F_Momentum_Factor_daily_CSV.zip',
           'F-F_Momentum_Factor_CSV.zip']
    for name in names:
        fetch('references/'+name,'https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/'+name,
              'reference_manifest',10_000_000)
        time.sleep(1)
    fetch('references/FRED_DGS10_DTB3.csv','https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS10,DTB3',
          'reference_manifest',10_000_000)


def bar_check(body):
    rows = list(csv.reader(io.StringIO(body.decode('utf-8-sig'))))
    dates = []
    bad = 0
    zero_volume = 0
    for row in rows:
        if len(row) != 6:
            raise ValueError('non-six-column CSV: ' + repr(row[:2]))
        d = datetime.strptime(row[0], '%m/%d/%Y').date().isoformat()
        o, h, l, c, v = map(float, row[1:])
        if not all(__import__('math').isfinite(x) for x in [o, h, l, c, v]):
            raise ValueError('non-finite field')
        bad += not (0 < l <= min(o, c) <= max(o, c) <= h and v >= 0 and v.is_integer())
        zero_volume += v == 0
        dates.append(d)
    if not rows:
        raise ValueError('empty response')
    return dict(rows=len(rows), first_date=min(dates), last_date=max(dates),
                duplicate_dates=len(dates)-len(set(dates)), monotonic=dates == sorted(dates),
                ohlcv_invalid_rows=bad, zero_volume_rows=zero_volume,
                columns=['date', 'open', 'high', 'low', 'close', 'volume'])


def prices(retry_network=False):
    src = ROOT / 'raw' / 'nasdaqlisted.txt'
    records = list(csv.DictReader(src.read_text().splitlines()[:-1], delimiter='|'))
    # Collect broad candidate layer; no name heuristic pretends to certify common stock.
    candidates = {r['Symbol']: r for r in records if r.get('Test Issue') == 'N' and r.get('ETF') == 'N'}
    for s in ['AAPL', 'MSFT', 'GOOG', 'GOOGL', 'TWTR', 'YHOO', 'FB', 'META', 'SIVB', 'SBNY', 'FRC', 'ATVI', 'CELG', 'ALXN', 'SPLK', 'XLNX', 'ABMD', 'CTXS']:
        candidates.setdefault(s, {'Symbol': s, 'candidate_reason': 'historical_event_probe_not_qualified'})
    (ROOT / 'derived' / 'price_candidates.json').write_text(json.dumps(candidates, ensure_ascii=False, indent=2))
    modes = [('raw', {'unadjusted': 1}), ('full', {}), ('split', {'splitadjusted': 1})]
    tasks = [(s, mode, params) for s in sorted(candidates) for mode, params in modes]
    previous = {}
    attempts = {}
    ledger_path = ROOT / 'price_manifest.jsonl'
    if ledger_path.exists():
        for line in ledger_path.read_text().splitlines():
            r = json.loads(line)
            previous[(r['symbol'], r['adjustment_mode'])] = r
            key=(r['symbol'], r['adjustment_mode'])
            attempts[key]=attempts.get(key,0)+1
    gate = threading.Lock()
    last = [0.0]
    local = threading.local()
    stop = threading.Event()

    def worker(task):
        symbol, mode, params = task
        if stop.is_set(): return None
        dest = ROOT / 'raw' / 'kibot' / mode / (symbol + '.csv')
        old = previous.get((symbol, mode))
        if old and old['status'] == 'downloaded' and dest.exists() and sha(dest) == old['sha256']:
            return None
        if old and old['status'] == 'failed' and not (retry_network and network_failure(old) and attempts[(symbol,mode)]<2):
            return None  # explicit failures retained; repair before a new attempt
        url = 'https://api.kibot.com/?' + urllib.parse.urlencode(dict(
            action='history', symbol=symbol, interval='daily', startdate='01/01/1900',
            enddate='11/30/2026', user='guest', password='guest', **params))
        rec = dict(symbol=symbol, adjustment_mode=mode, url=url, path=str(dest),
                   attempted_at_utc=now(), identity_status='VENDOR_TICKER_UNQUALIFIED',
                   research_status='QUARANTINED_PENDING_IDENTITY_ELIGIBILITY_AND_CROSS_MODE_QA',
                   license_status='vendor_license_internal_use_archive_no_redistribution',
                   timestamp_semantics='session_date_America/New_York_not_publication_time')
        try:
            with gate:
                time.sleep(max(0, 0.25 - (time.monotonic() - last[0])))
                last[0] = time.monotonic()
            if not hasattr(local, 'client'):
                local.client = requests.Session()
            r = local.client.get(url, headers={'User-Agent': UA}, timeout=(15, 90))
            if r.status_code in [401,403,429] or re.match(r'^(401|403|429)\b',r.content[:100].decode('utf-8',errors='replace').strip()):
                rec['source_halt']=True
                raise ValueError('authorization/rate refusal; stop source batch, no automatic bypass')
            r.raise_for_status()
            if len(r.content) > 10_000_000:
                raise ValueError('10MB per-series cap')
            check = bar_check(r.content)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(r.content)
            rec.update(status='downloaded', downloaded_at_utc=now(), http_status=r.status_code,
                       bytes=len(r.content), sha256=sha(dest), **check)
        except Exception as e:
            rec.update(status='failed', error=repr(e))
            if 'r' in locals():
                ep = ROOT / 'evidence' / (symbol + '_' + mode + '.error.txt')
                ep.write_bytes(r.content[:4096])
                rec['error_path'] = str(ep)
        return rec

    done = 0
    consecutive_network_failures = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        for rec in pool.map(worker, tasks):
            if rec:
                log('price_manifest', rec)
                done += 1
                consecutive_network_failures=consecutive_network_failures+1 if rec['status']=='failed' and network_failure(rec) else 0
                if consecutive_network_failures>=10:
                    stop.set()
                    print('STOP: ten consecutive network failures; remaining queued requests skipped',flush=True)
                if rec.get('source_halt'):
                    stop.set()
                    print('STOP: authorization/rate refusal; remaining queued requests skipped',flush=True)
                if done % 100 == 0:
                    print('new price requests', done, 'of', len(tasks), flush=True)
    print('price request loop ended', len(candidates), 'candidate tickers', len(tasks), 'planned series',
          'circuit_stop',stop.is_set(),flush=True)


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('stage', choices=['bootstrap', 'bulk', 'prices', 'fsds', 'terminal_events', 'references'])
    p.add_argument('--retry-network',action='store_true',help='One bounded retry for recorded network failures only')
    args=p.parse_args()
    if args.stage=='prices': prices(args.retry_network)
    else: globals()[args.stage]()

"""Download the purchased full-history tables without logging signed URLs or secrets."""
import concurrent.futures
import datetime
import hashlib
import json
from pathlib import Path
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parent
TABLES = ['descriptions', 'tickers', 'fundamentals', 'daily', 'actions', 'events',
          'sp500', 'stocks', 'funds', 'metrics', 'insiders', 'holdings',
          'holdings_ticker', 'holdings_investor']
KEY = (Path.home() / '.config/quant-research/sharadar.key').read_text().strip()


def collect(table):
    target = ROOT / 'raw' / (table + '.zip')
    receipt = ROOT / 'evidence' / (table + '.json')
    if target.exists() and receipt.exists():
        previous = json.loads(receipt.read_text())
        if previous.get('status') == 'DOWNLOADED' and target.stat().st_size == previous['bytes']:
            print(json.dumps({'table': table, 'status': 'REUSED'}), flush=True)
            return previous
    result = {'table': table, 'history': 'full',
              'endpoint': 'https://api.sharadar.com/v1.0/data/' + table,
              'requested_at': datetime.datetime.now(datetime.timezone.utc).isoformat()}
    for attempt in range(1, 4):
        partial = target.with_suffix('.partial')
        try:
            url = result['endpoint'] + '?' + urllib.parse.urlencode({'api_key': KEY, 'years': 'full'})
            with urllib.request.urlopen(url, timeout=90) as response:
                size = int(response.headers.get('Content-Length', '0'))
                if size and size > shutil.disk_usage(ROOT).free - 15 * 1024**3:
                    raise RuntimeError('INSUFFICIENT_DISK_SPACE')
                digest = hashlib.sha256()
                downloaded = 0
                with partial.open('wb') as output:
                    while chunk := response.read(4 * 1024**2):
                        output.write(chunk)
                        digest.update(chunk)
                        downloaded += len(chunk)
                if size and downloaded != size:
                    raise RuntimeError('CONTENT_LENGTH_MISMATCH')
            with zipfile.ZipFile(partial) as archive:
                members = [{'name': i.filename, 'bytes': i.file_size, 'crc32': i.CRC}
                           for i in archive.infolist()]
            partial.replace(target)
            result.update(status='DOWNLOADED', bytes=downloaded, sha256=digest.hexdigest(),
                          members=members, completed_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
            break
        except urllib.error.HTTPError as error:
            result.update(status='FAILED', http_status=error.code)
            if error.code not in (429, 500, 502, 503, 504):
                break
            time.sleep(attempt * 2)
        except Exception as error:
            result.update(status='FAILED', error_type=type(error).__name__)
            if isinstance(error, RuntimeError):
                result['reason'] = str(error)
                break
            time.sleep(attempt * 2)
    receipt.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(result, ensure_ascii=False), flush=True)
    return result


if __name__ == '__main__':
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(collect, TABLES))
    manifest = {'snapshot': 'Sharadar_full_history_2026-12-01', 'tables': results,
                'credential_included': False,
                'status': 'DOWNLOADED' if all(x['status'] == 'DOWNLOADED' for x in results) else 'INCOMPLETE'}
    (ROOT / 'download_manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2))

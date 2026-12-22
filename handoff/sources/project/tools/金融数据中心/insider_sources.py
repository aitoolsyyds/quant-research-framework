"""Collect public SEC Form 3/4/5 quarterly extracts. Never send vendor records."""
import hashlib
import os
import re
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

from center import M, O, V, check, external_output_lock, guard, now, read, sha
from evidence import save_new

HOST = 'https://www.sec.gov'
PAGE = HOST + '/data-research/sec-markets-data/insider-transactions-data-sets'
ROOT = O / '01_原始数据源/SEC/内部人交易' / V
TABLES = {'SUBMISSION', 'REPORTINGOWNER', 'NONDERIV_TRANS', 'NONDERIV_HOLDING',
          'DERIV_TRANS', 'DERIV_HOLDING', 'OWNER_SIGNATURE', 'FOOTNOTES'}

def inspect(path, suffix):
    if suffix == '.zip':
        with zipfile.ZipFile(path) as z:
            tables = {Path(k).stem.upper(): k for k in z.namelist() if k.lower().endswith('.tsv')}
            check(len(tables) == len([n for n in z.namelist() if n.lower().endswith('.tsv')])
                  and set(tables) == TABLES, 'unexpected SEC members ' + str(list(tables)))
            check(z.testzip() is None, 'SEC CRC failure')
            headers = {}
            for key, member in tables.items():
                with z.open(member) as file:
                    header = file.readline(8192).decode('utf-8-sig').rstrip('\r\n').split('\t')
                    check('ACCESSION_NUMBER' in header and len(header) == len(set(header)), key)
                    headers[key] = header
            return headers
    if suffix == '.pdf':
        check(path.read_bytes().startswith(b'%PDF-'), 'PDF format')
    else:
        check('Insider Transactions Data Sets' in path.read_text() and
              '_form345.zip' in path.read_text(), 'not SEC directory')
    return {}

def proof(path, url):
    meta = read(path.with_name(path.name+'.json'))
    check(meta['url'] == url and path.stat().st_size == meta['bytes']
          and meta['sha256'] == sha(path), 'SEC cache mismatch '+path.name)
    return meta

def acquire(name, url):
    path = ROOT / name
    receipt = ROOT / (name + '.json')
    tmp = ROOT / (name + '.part')
    guard(path, 2 << 30)
    if receipt.exists():
        if not path.exists() and tmp.exists() and sha(tmp) == read(receipt)['sha256']:
            tmp.rename(path)
        return proof(path, url)
    check(not path.exists() and url.startswith(HOST+'/'), 'unexpected SEC target')
    req = urllib.request.Request(url, headers={'User-Agent':'Quant research contact contact.invalid'})
    time.sleep(1.05)
    digest = hashlib.sha256()
    with urllib.request.urlopen(req, timeout=90) as r:
        check(r.status == 200 and r.geturl() == url, 'SEC response')
        length = r.headers.get('Content-Length')
        with tmp.open('wb') as out:
            while chunk := r.read(1 << 20):
                digest.update(chunk)
                out.write(chunk)
                check(out.tell() < (512 << 20), 'unexpected download size')
            out.flush()
            os.fsync(out.fileno())
        check(tmp.stat().st_size and (length is None or int(length) == tmp.stat().st_size),
              'SEC length')
        meta = dict(url=url, at=now(), modified=r.headers.get('Last-Modified'),
                    length=length, bytes=tmp.stat().st_size, sha256=digest.hexdigest(),
                    headers=inspect(tmp, path.suffix), program=sha(Path(__file__)))
    guard(tmp)
    check(sha(tmp) == meta['sha256'], 'readback')
    save_new(receipt, meta)
    tmp.rename(path)
    print(name, meta['bytes'], flush=True)
    return proof(path, url)

def links():
    paths = re.findall(r'href="(/files/[\w./-]+/(\d{4}q[1-4])_form345\.zip)"',
                       (ROOT/'directory.html').read_text(), flags=re.I)
    result = {q.lower(): HOST + path for path, q in paths}
    check(len(result) == len(paths) and len(result) > 0 and
          len(re.findall(r'_form345\.zip"', (ROOT/'directory.html').read_text(), re.I)) == len(paths),
          'SEC directory needs review')
    return result

def run():
    guard(ROOT, 4 << 30)
    ROOT.mkdir(parents=True, exist_ok=True)
    page = acquire('directory.html', PAGE)
    quarters = links()
    print('public index',len(quarters),min(quarters),max(quarters),flush=True)
    save_new(ROOT/'quarterly.json',dict(directory=page['sha256'], urls=quarters))
    acquire('readme.pdf', HOST + '/files/insider_transactions_readme.pdf')
    for q in dict.fromkeys([max(quarters), '2008q1', *sorted(quarters, reverse=True)]):
        if q in quarters:
            try:
                acquire(q+'.zip', quarters[q])
            except (urllib.error.URLError, TimeoutError, ConnectionError, zipfile.BadZipFile) as exc:
                code = getattr(exc, 'code', None)
                record = dict(quarter=q, at=now(), error=type(exc).__name__, http=code,
                              retry_after=exc.headers.get('Retry-After') if code else None)
                save_new(ROOT/(q+'-failed-'+str(time.time_ns())+'.json'), record)
                print(record, flush=True)
                if code in (401,403,429) or record['retry_after']:
                    raise
    missing = [q for q in quarters if not (ROOT/(q+'.zip.json')).exists()]
    print('missing', missing)
    check(not missing, 'unresolved SEC quarters')

if __name__ == '__main__':
    with external_output_lock(M/'内部人来源.lock'):
        run()

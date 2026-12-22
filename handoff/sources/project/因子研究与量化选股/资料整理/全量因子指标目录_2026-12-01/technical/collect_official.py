"""Archive public TA-Lib documentation and pinned definition sources; no market data."""
from pathlib import Path
import concurrent.futures as cf
import hashlib
import json
import re
import urllib.request

BASE = Path(__file__).resolve().parent
SHA = '092329eef3c36a7d7894cede70d8c685e0673516'
ROOT = 'https://raw.githubusercontent.com/TA-Lib/ta-lib/' + SHA + '/'

def get(url, relative):
    path = BASE / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        request = urllib.request.Request(url, headers={'User-Agent': 'quant-research-documentation/1.0'})
        with urllib.request.urlopen(request, timeout=45) as r:
            data = r.read()
        path.write_bytes(data)
    data = path.read_bytes()
    return {'url': url, 'path': relative, 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}

def main():
    records = [get('https://ta-lib.org/functions/index.md', 'sources/functions_index.md')]
    index = (BASE / records[0]['path']).read_text()
    functions = []
    group = ''
    for line in index.splitlines():
        if line.startswith('## '):
            group = line[3:]
        m = re.match(r'\* \[([A-Z0-9_]+)\]\((/functions/[^)]+\.md)\) — (.*)', line)
        if m:
            name, url, title = m.groups()
            functions.append({'name': name, 'category': group, 'title': title, 'url': 'https://ta-lib.org' + url})
    assert functions and len(functions) == len({f['name'] for f in functions})
    (BASE/'function_inventory.json').write_text(json.dumps(functions, ensure_ascii=False, indent=2)+'\n')
    jobs = []
    for f in functions:
        n = f['name'].lower()
        jobs.append((f['url'], 'sources/docs/'+n+'.md'))
        for ext in ['c','yaml']:
            p = 'ta_codegen/input/'+n+'/'+n+'.'+ext
            jobs.append((ROOT+p, 'sources/pinned/'+p))
    for p in ['llms.txt','functions/stability.md','spec/lookback/index.md','spec/versions/index.md','spec/inputs-outputs/index.md','spec/auto-stabilization/index.md','api/candle-settings/index.md','api/candlestick-outputs/index.md','spec/settings-threads/index.md']:
        jobs.append(('https://ta-lib.org/'+p, 'sources/docs/'+p.replace('/','__')))
    for p in ['LICENSE','CHANGELOG.md','src/ta_common/ta_global.c','src/ta_func/ta_utility.h','src/ta_func/ta_utility.c','ta_codegen/input/helpers/candlestick.c']:
        jobs.append((ROOT+p,'sources/pinned/'+p))
    errors=[]
    with cf.ThreadPoolExecutor(max_workers=10) as pool:
        futures={pool.submit(get,*j):j for j in jobs}
        for fut in cf.as_completed(futures):
            try: records.append(fut.result())
            except Exception as e: errors.append({'url':futures[fut][0], 'error':str(e)})
    (BASE/'source_manifest.json').write_text(json.dumps({'snapshot_date':'2026-12-01','commit':SHA,'sources':records,'errors':errors},ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'functions':len(functions),'sources':len(records),'errors':errors},ensure_ascii=False))

if __name__=='__main__': main()

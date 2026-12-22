"""Download pinned official source archives for inspection only; never execute them."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import urllib.request,hashlib,json,time
P=Path(__file__).resolve().parent
SOURCES={'talib':('TA-Lib/ta-lib','092329eef3c36a7d7894cede70d8c685e0673516'),'qlib':('microsoft/qlib','54355232463878d2eebb91fe0ee5fa7fa1f5976c'),'jkp':('bkelly-lab/jkp-data','8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'),'osap':('OpenSourceAP/CrossSection','9f053398c4995651d822e90d81526d0644c6f3e5')}
def fetch(item):
 name,(repo,commit)=item;url=f'https://codeload.github.com/{repo}/zip/{commit}';p=P/(name+'_official_pinned.zip');r={'name':name,'repository':repo,'commit':commit,'url':url}
 try:
  with urllib.request.urlopen(url,timeout=45)as f:data=f.read(100_000_001)
  if len(data)>100_000_000:raise ValueError('SOURCE_ARCHIVE_SIZE_CAP')
  p.write_bytes(data);r.update(status='DOWNLOADED',bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
 except Exception as e:r.update(status='FAILED',error=str(e))
 return r
with ThreadPoolExecutor(max_workers=4)as e:rows=list(e.map(fetch,SOURCES.items()))
(P/'official_fetch_receipts.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2));print(json.dumps(rows,ensure_ascii=False,indent=2))

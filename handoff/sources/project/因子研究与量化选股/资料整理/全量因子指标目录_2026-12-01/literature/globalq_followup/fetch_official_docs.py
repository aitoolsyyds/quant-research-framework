"""Bounded primary-site documentation requests;no market data."""
from pathlib import Path
import requests,hashlib,json,datetime
ROOT=Path(__file__).resolve().parent
def fetch(name,url):
 p=ROOT/'sources'/name
 manifest=ROOT/'retrieval_manifest.jsonl'
 if manifest.exists() and any(json.loads(line).get('url')==url for line in manifest.read_text().splitlines() if line):
  print(name,'ATTEMPT_ALREADY_RECORDED_NO_RETRY');return
 if p.exists():print(name,'EXISTS_SKIP');return
 r=None
 try:
  r=requests.get(url,timeout=18);rec=dict(name=name,url=url,status=r.status_code,final_url=r.url,content_type=r.headers.get('Content-Type'),received_bytes=len(r.content))
  if r.ok:
   p.write_bytes(r.content);rec.update(local_path=str(p.resolve()),sha256=hashlib.sha256(r.content).hexdigest())
 except Exception as e:rec=dict(name=name,url=url,status='REQUEST_FAILED',error_type=type(e).__name__,error=str(e)[:220])
 rec['retrieved_at_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
 with (ROOT/'retrieval_manifest.jsonl').open('a') as f:f.write(json.dumps(rec,ensure_ascii=False)+'\n')
 print(json.dumps(rec,ensure_ascii=False),flush=True)
if __name__=='__main__':
 for n,u in [('www_testing.html','https://www.global-q.org/testingportfolios.html'),('www_factors.html','https://www.global-q.org/factors.html'),('author_research.html','https://theinvestmentcapm.com/research.html'),('author_home.html','https://theinvestmentcapm.com/')]:fetch(n,u)

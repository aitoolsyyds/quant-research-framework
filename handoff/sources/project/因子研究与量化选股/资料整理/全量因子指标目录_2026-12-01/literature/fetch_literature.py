"""Fetch only public research definitions/code, never market datasets or credentials."""
from pathlib import Path
import requests,json,hashlib,datetime
ROOT=Path(__file__).resolve().parent
SRC=ROOT/'sources'
def fetch(name,url):
 p=SRC/name
 if p.exists():
  print(name,'EXISTS_SKIP_NO_REDOWNLOAD');return
 r=requests.get(url,timeout=45);rec=dict(name=name,url=url,status=r.status_code,downloaded_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
 if r.ok:
  p=SRC/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(r.content);rec.update(bytes=len(r.content),sha256=hashlib.sha256(r.content).hexdigest(),local_path=str(p.resolve()))
 with (ROOT/'retrieval_manifest.jsonl').open('a') as f:f.write(json.dumps(rec,ensure_ascii=False)+'\n')
 print(name,r.status_code,len(r.content))
if __name__=='__main__':
 sha=json.loads((SRC/'jkp_commit.json').read_text())['sha'];base=f'https://raw.githubusercontent.com/bkelly-lab/jkp-data/{sha}/'
 for path in ['src/jkp/data/resources/characteristics.csv','src/jkp/data/resources/factor_details.xlsx','src/jkp/data/resources/themes/themes.csv','src/jkp/data/resources/themes/theme_descriptions.csv','src/jkp/data/aux_functions.py','src/jkp/data/portfolio.py','documentation/documentation.tex','documentation/documentation.bib','LICENSE','DATA_LICENSE','CHANGELOG_DATA.md']:
  fetch('jkp/'+path,base+path)
 for name,url in [('jkp_home.html','https://jkpfactors.com/'),('global_q_home.html','https://global-q.org/'),('global_q_testing_2025.pdf','https://global-q.org/uploads/1/2/2/6/122679606/portfoliostd_2025may.pdf')]:fetch(name,url)

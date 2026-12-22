"""Fetch algorithm documentation, never market data or computed indicators."""
import concurrent.futures,hashlib,json
from pathlib import Path
import requests
from bs4 import BeautifulSoup

H=Path(__file__).resolve().parent
rows=json.loads((H/'527项完整证据.json').read_text())
OUT=H/'指标手册资料';OUT.mkdir(exist_ok=True)
def one(r):
    name=r['定义ID'].split(':')[-1];url=r['公式或定义证据URL']
    try:
        with requests.get(url,timeout=30,stream=True)as response:
            response.raise_for_status();body=response.raw.read(1_000_001,decode_content=True)
            if len(body)>1_000_000:raise ValueError('Documentation byte budget exceeded')
        soup=BeautifulSoup(body.decode('utf-8'),'html.parser');main=soup.find('main')or soup
        sections={}
        for heading in main.find_all('h2'):
            content=[]
            for sibling in heading.next_siblings:
                if getattr(sibling,'name',None)=='h2':break
                if getattr(sibling,'name',None):
                    for extra in sibling.select('.katex-html,.MathJax'):extra.decompose()
                    content.append(sibling.get_text(' ',strip=True))
            sections[heading.get_text(' ',strip=True)]=' '.join(content)
        return name,dict(url=url,sha256=hashlib.sha256(body).hexdigest(),title=main.find('h1').get_text(' ',strip=True),sections={k:v for k,v in sections.items()if k in ['Summary','Formula','Notes','Inputs','Outputs','Parameters']})
    except Exception as e:return name,dict(url=url,error=str(e))
if __name__=='__main__':
    with concurrent.futures.ThreadPoolExecutor(max_workers=8)as pool:
        data=dict(pool.map(one,[r for r in rows if r['来源']=='TALIB']))
    (OUT/'TALIB_216官方说明.json').write_text(json.dumps(data,ensure_ascii=False,indent=2))
    print(json.dumps({'fetched':sum('error'not in v for v in data.values()),'failures':{k:v for k,v in data.items()if 'error'in v}},ensure_ascii=False))

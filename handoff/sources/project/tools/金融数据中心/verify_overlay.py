"""Separate exact-cent replay from the retained filing and candidate partition."""
from center import O,M,V,check,guard,sha,read,write,now,external_output_lock
from quality import Q
from normalize import connect
from html.parser import HTMLParser
from pathlib import Path
from fractions import Fraction
import re
class Filing(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts=[]
    def handle_data(self,data):self.parts.append(data)
def verify():
    rec=read(Q/'Q21_symbol_changes.json')
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256']==rec['catalog'],'catalog mismatch')
    p=Path(rec['overlay'])
    check(p.parent==Q/'corrections' and sha(p)==rec['sha256'],'overlay')
    x=read(p)
    check((x['snapshot'],x['dataset'],x['ticker'],x['date'],x['field'],x['unit'],x['published'])==(V,'stocks','TBRA','2015-04-30','closeunadj','USD/share',False),'scope')
    rel='1311596/000119312515177372/d922598d8k.htm'
    file=O/'01_原始数据源/SEC/原始申报文件'/rel
    check(x['evidence']['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and sha(file)==x['evidence']['sha256'],'issuer')
    parser=Filing()
    parser.feed(file.read_text(errors='replace'))
    body=' '.join(' '.join(parser.parts).split())
    m=re.search(r'\$([0-9]+[.][0-9]{2})\s*\(which price is equal to the closing price of Regado.{1,6}common stock on April 30, 2015, as adjusted by the (\d+)-for-(\d+) reverse split',body)
    check(m is not None,'filing context')
    adjusted,a,b=m.groups()
    price=Fraction(adjusted)*int(b)/int(a)
    check((price*100).denominator==1 and price==Fraction(x['new']) and price!=Fraction(x['old']),'reverse computation')
    manifest=O/'02_标准化数据/stocks'/V/'manifest.json'
    check(sha(manifest)==ref['manifests']['stocks'] and read(manifest)['sha256']==x['source_sha256'],'source')
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        result=q("""select s.close,s.closeunadj,t.permaticker from src.candidate.stocks s join src.candidate.tickers t using(ticker)
          where s.ticker='TBRA' and s.date='2015-04-30' and t."table"='stocks'""").fetchall()
        check(result==[(adjusted,x['old'],x['permaticker'])],'row')
        q("""create temp table trial as select ticker,date,close,closeunadj original_closeunadj,
           case when date='2015-04-30' then ? else closeunadj end closeunadj from src.candidate.stocks where ticker='TBRA'""",[x['new']])
        check(q('select date,closeunadj from trial where original_closeunadj<>closeunadj').fetchall()==[(x['date'],x['new'])],'spillover')
    write(Q/'Q22_overlay.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',overlay_sha256=sha(p),verified_cents=int(price*100),
        isolated_rows_changed=1,scope='Separate arithmetic and target replay of same filing only. No independent quote or historical availability confirmed. No release.',published=False))
    print('isolated cents',int(price*100))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'更正.lock'):verify()

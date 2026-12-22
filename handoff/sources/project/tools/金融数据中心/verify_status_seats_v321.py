"""Audit status annotations against underlying rank files and downloaded receipts, with no outcomes."""
import csv,hashlib,json
from pathlib import Path
from collections import Counter
from html.parser import HTMLParser
from datetime import datetime
from status_seats_v321 import REPORT,DEST
from status_filings_v321 import CURRENT,STATUS,REG,RAW
from center import M,guard,check,external_output_lock
from trial_v32 import task_check,record
from evidence import save_new
SCRIPT=Path(__file__).resolve()
AUDIT=DEST/('独立验收-'+hashlib.sha256(SCRIPT.read_bytes()).hexdigest()[:12]+'.json')
def digest(p):
    with p.open('rb') as h:return hashlib.file_digest(h,'sha256').hexdigest()
def obj(p):return json.loads(p.read_bytes())
def table(p):
    with p.open(encoding='utf-8-sig',newline='') as h:return list(csv.DictReader(h))
def key(x):return (x['永久ID'],x['信号日'],x['代码'])
def mapping(p):
    rs=table(p)
    m={key(x):x for x in rs}
    check(len(m)==len(rs),'duplicate '+str(p))
    return m
class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
        self.cells=[]
        self.cell=False
        self.boards=[]
        self.ref=[]
        self.local=[]
    def handle_starttag(self,tag,attrs):
        check(tag not in ('script','iframe','img','form','object'),'active')
        a=dict(attrs)
        if tag=='h2':self.boards.append(a['id'])
        if tag=='tr':self.cells=[];self.local=[]
        if tag=='td':self.cells.append('');self.cell=True
        if tag=='a':
            l=a['href']
            self.links.append(l)
            if self.cell:self.local.append((DEST/l).resolve())
    def handle_data(self,data):
        if self.cell:self.cells[-1]+=data
    def handle_endtag(self,tag):
        if tag=='td':self.cell=False
        if tag=='tr' and self.cells:self.ref.append((self.boards[-1],self.cells,self.local))
def main():
    task_check()
    guard(AUDIT,2<<30)
    proof=obj(REPORT)
    check(digest(REPORT)=='833377b7c86f442589cc98bb042f422d542f7c5952ef027ac0ac8c0ff449a7e3','report')
    for name,d in {**proof['pins'],**proof['files']}.items():check(digest(DEST/name)==d,name)
    old=mapping(STATUS.parent/'全池状态.csv')
    reg=mapping(REG.parent/'全池登记线索.csv')
    pool=mapping(DEST/'全池与名次.csv')
    check(len(pool)==5283 and pool.keys()==reg.keys()==old.keys(),'coverage')
    for k,r in pool.items():
        check(old[k].items()<=r.items() and reg[k]['CIK']==r['CIK'] and r['正式可交易性']=='待核','pool mismatch')
    roster=table(DEST/'逐席核对.csv')
    prior=table(CURRENT.parent/'逐席风险与依据.csv')
    check(len(roster)==len(prior)==100 and all(a.items()<=b.items() for a,b in zip(prior,roster)),'top changes')
    page=Page()
    page.feed((DEST/'五榜与公告.html').read_text())
    page.close()
    check(len(page.ref)==100 and len(set(page.boards))==len(page.boards)==5,'page')
    for h in page.links:
        if h.startswith('#'):check(h[1:] in page.boards+['top'],'anchor')
        else:check((DEST/h).is_file() and (DEST/h).resolve().is_relative_to(Path('/Volumes/量化研究数据/计算结果')),h)
    index=table(DEST/'原件索引.csv')
    cited=set()
    for r in index:
        path=RAW/r['原件']
        meta=path.with_suffix('.htm.json')
        m=obj(meta)
        check(m['sha256']==r['摘要']==digest(path) and m['bytes']==path.stat().st_size and digest(meta)==r['回执摘要'],'body')
        check(m['url']==r['链接'] and m['at']==r['本机取件UTC'] and str(path)==r['本地路径'],'receipt')
        check(path.parent.name==r['申报号'].replace('-','') and int(path.parent.parent.name)==int(pool[key(r)]['CIK']),'issuer')
        check(r['申报日']<=r['信号日'] and datetime.fromisoformat(r['SEC接收UTC'])<=datetime.fromisoformat(r['本机取件UTC']),'arrival')
        if r['逐席引用']=='是':cited.add((key(r),r['原件']))
    check(len(index)==len({r['原件'] for r in index})==144 and len(cited)==23,'originals')
    check(cited=={(key(r),f) for r in roster for f in r['依据文件'].split(' | ') if f},'selection')
    ranks=0
    for j,v in enumerate(page.boards):
        rs=mapping(CURRENT.parent/(v+'.csv'))
        block=roster[j*20:(j+1)*20]
        title=block[0]['榜单']
        check(rs.keys()=={k for k in pool if k[1]==block[0]['信号日']},'universe')
        for k,a in rs.items():
            check((a['名次'] or '未评分')==pool[k][title],'full rank')
            ranks+=1
        scored=sorted((int(a['名次']),k) for k,a in rs.items() if a['名次'])
        check([n for n,k in scored]==list(range(1,len(scored)+1)),'rank sequence')
        for i,r in enumerate(block):
            k=key(r)
            check((i+1,k)==scored[i] and r['百分位得分']==rs[k]['百分位得分'] and pool[k]['状态']==r['交易所状态'],'score')
            b,cols,links=page.ref[j*20+i]
            check(b==v and len(cols)==5 and cols[0]==str(i+1) and cols[1]==k[2]+r['证券名称']+k[0],'rendered id')
            check(cols[2].startswith(format(float(r['百分位得分']),'.2f')) and cols[4].startswith(r['交易所状态']) and r['事项'] in cols[4],'rendered text')
            check(set(links)=={(RAW/f).resolve() for x,f in cited if x==k},'citation')
    dates=table(DEST/'短线观察日历.csv')
    check([r['终点开盘纽约'][:10] for r in dates]==['2026-12-18','2026-12-24','',''] and all(r['起点开盘纽约']=='2026-12-17T09:30:00-05:00' for r in dates),'calendar')
    check(all(not proof[k] for k in ['formal','returns_read']) and ranks==13213,'boundary')
    data=dict(code=digest(SCRIPT),input=str(REPORT),digest=digest(REPORT),pool=len(pool),rank_cells=ranks,top=len(roster),
      unique=len(set(map(key,roster))),flags=dict(Counter(r['交易所状态'] for r in roster)),references=len(cited),documents=len(index),
      links=len(page.links),formal=False,returns_read=False,scope='逐席、全池原始列和名次、申报原件及收件、页面与窗口。未确认完整交易状态、实盘资格或方法价值。')
    h=save_new(AUDIT,data)
    record('03',AUDIT)
    print(AUDIT,h,data)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()

"""Typed CSV output and independent reader for the five-board diagnostic."""
from decimal import Decimal
from verify_long_reference_v321 import REPORT as OLD,OUT as PREVIOUS,view,PAGE
from hold_actions_v321 import REPORT as HOLD
from gap_alias_v321 import LONG,SHORT,PROOF,LATEST,OUT as ALIASES,TAPE
from trial_v32 import task_check,bind,csvfile,record
from verify_trial_v32 import rows
from center import M,check,guard,read,write,external_output_lock,sha
from html.parser import HTMLParser
from tempfile import TemporaryDirectory
from pathlib import Path
from urllib.parse import unquote,quote
from os.path import relpath
import csv
CODE=Path(__file__).resolve()
OUT=PREVIOUS.parent/('五榜阅读-'+sha(CODE)[:12])
REPORT=OUT/'读回.json'
FIELDS=['动量%','毛利资产比%','ROC10%','NATR14%']
def typed(path,group):
    keys=list(group[0])
    table=[keys]
    for r in group:
        row=[]
        for key in keys:
            v=r[key]
            if key in FIELDS and v:
                v=Decimal(v.removeprefix("'"))
                check(v.is_finite(),'value')
            row.append(v)
        table.append(row)
    csvfile(path,table)
    with path.open(encoding='utf-8-sig',newline='') as f:
        rd=list(csv.DictReader(f))
    check(len(rd)==len(group),'readback')
    for a,b in zip(rd,group):
        for name in keys:
            if name in FIELDS and b[name]:check(Decimal(a[name])==Decimal(b[name].removeprefix("'")),'number')
            else:check(a[name]==b[name] or (a[name]=="'"+b[name] and b[name].startswith(('=','+','-','@'))),'text '+name)
    return rd

class Reader(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
        self.tr=[]
        self.live=False
    def handle_starttag(self,t,attrs):
        if t=='a':self.links.append(dict(attrs)['href'])
        if t=='tr':self.tr.append([])
        if t=='td':self.tr[-1].append('')
        self.live=t=='td'
    def handle_data(self,s):
        if self.live:self.tr[-1][-1]+=s
    def handle_endtag(self,t):self.live=False

def run(td):
    task_check()
    pins={}
    bind(OLD,'d1a3be25b5c400ffe386634153ee1a7e7c3d8c626dbb96b0b8c396a4411d08ae',pins)
    before=read(OLD)
    for path,h in before['pins'].items():bind(Path(path),h,pins)
    for n,h in before['files'].items():bind(PREVIOUS/n,h,pins)
    check(OUT.parent==PREVIOUS.parent,'paths')
    text=(PREVIOUS/PAGE).read_text()
    text=text.replace('<nav>','<p><a href="'+quote('五榜前20.csv')+'">下载五榜前 20（100 席）</a> · 指标百分比按百分数显示，例如 2.5 代表 2.5%。</p><nav>')
    groups=[]
    for i,k in enumerate(LONG+SHORT):
        p=(HOLD.parent if i<3 else TAPE)/(k+'.csv')
        name=p.name
        raw=rows(p)
        groups.append(typed(td/name,raw))
        text=text.replace('href="'+quote(relpath(p,OUT))+'"','href="'+name+'"')
    (td/PAGE).write_text(text)
    a=typed(td/'五榜前20.csv',rows(PREVIOUS/'五榜前20.csv'))
    r=Reader()
    r.feed((td/PAGE).read_text())
    b=[x for x in r.tr if x]
    check(len(a)==len(b)==100 and len(r.links)==27,'page')
    for p in r.links:
        if not p.startswith(('#','https:')):check((td/unquote(p)).is_file(),'link '+p)
    for i,g in enumerate(groups):
        for j,x in enumerate(g[:20]):
            y,z=a[i*20+j],b[i*20+j]
            check(y['代码']==x['代码']==z[1] and x['名次']==y['名次']==z[0]==str(j+1) and y['名称']==x['证券名称'] and y['得分']==x['百分位得分'],'position')
            check(all(y[f]==x.get(f,'') for f in FIELDS+['状态','风险核验','永久ID','信号日']),'column')
            show=[['动量%'],['毛利资产比%'],['动量%','毛利资产比%'],['ROC10%'],['ROC10%']][i]
            check(z[3]==' / '.join(f'{float(y[key]):.2f}%' for key in show) and z[2]==f'{float(y["得分"]):.3f}','html')
    return dict(formal=False,grade='C',returns_read=False,pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
      supersedes=str(PREVIOUS/'五榜前20.csv'),reason='首版反转榜20行负数在CSV中有文本前缀。仅更换显示和数值导出，排名未变。',
      seats=len(a),unique=len({x['永久ID'] for x in a}),all_rows=sum(map(len,groups)),links=len(r.links))
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=HOLD.parent) as tmp:
        td=Path(tmp)
        doc=run(td)
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==h for n,h in doc['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),doc['seats'],doc['unique'],doc['all_rows'])

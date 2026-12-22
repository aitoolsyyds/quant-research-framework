"""05. First-party statements for priority cases, including older pre-inline filings."""
from fy_primary_v321 import OUT as ARCH,schedule,verify_doc,RAW
from fy_fsds_v321 import REPORT as PKG,OUT as FS
from fy_priority_v321 import Path,sha,read,write,check,guard,bind,Counter,external_output_lock,task_check,record,csvfile,M,TemporaryDirectory,rows
from annual_period_v321 import extract
from collections import defaultdict
from datetime import date
from decimal import Decimal as D
import xml.etree.ElementTree as ET
import sys,hashlib
from html.parser import HTMLParser
import re
class Tables(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.tables=[]
        self.stack=[]
        self.before=''
    def handle_starttag(self,t,a):
        if t=='table':
            self.tables.append([self.before,[]])
            self.stack.append(len(self.tables)-1)
        if not self.stack:return
        rows=self.tables[self.stack[-1]][1]
        if t=='tr':rows.append([])
        if t in ('td','th') and rows:rows[-1].append('')
        if t=='br':self.handle_data(' ')
    def handle_endtag(self,t):
        if t=='table' and self.stack:self.stack.pop()
    def handle_data(self,s):
        if self.stack:
            rows=self.tables[self.stack[-1]][1]
            if rows and rows[-1]:rows[-1][-1]+=s
        else:self.before=(self.before+s+' ')[-650:]
def normalize(s):
    return ' '.join(s.replace('\u200b','').split()).lower()
def load_tables(p):
    parser=Tables()
    parser.feed(p.read_text(encoding='utf8',errors='replace'))
    parser.close()
    for i,(before,rs) in enumerate(parser.tables):
        yield i,normalize(before),[[normalize(x) for x in row if normalize(x)] for row in rs]

def printed(p,r):
    hints=[]
    for i,before,rs in load_tables(p):
        if len(rs)<4:continue
        head=' '.join(' '.join(row) for row in rs[:6])
        for j,row in enumerate(rs):
            if len(row)<2:continue
            k=row[0].strip(' :.')
            if k=='total assets':field='资产USD'
            elif k in ('gross profit','gross margin','gross loss','gross profit (loss)','gross (loss) profit','gross profit (deficit)'):field='毛利USD'
            else:continue
            num=next((v for v in row[1:] if not re.fullmatch(r'[$( ]*',v)),None)
            if not num or not re.fullmatch(r'\(?\$?[\d,]+(?:\.\d+)?\)?',num):continue
            face=re.sub('[(),$]','',num)
            if not face:continue
            signed=D(face)*(-1 if '(' in num or row[1]=='(' else 1)
            prefix=before[-260:]+' '+head
            units=set(re.findall(r'\b(?:in|amounts in|dollars in)\s+(thousands|millions)\b',prefix))
            multiplier=None
            if len(units)==1:multiplier={'thousands':1000,'millions':1000000}[next(iter(units))]
            year=r['期末'][:4] in head or r['SEC年度'] in head or r['期末'][:4] in before[-130:]
            title=bool(re.search('balance sheets?|statements? of financial (?:position|condition)' if field=='资产USD' else
                      r'statements? of (?:operations|earnings|income|loss|profit)|income statements?',prefix))
            if not (year and title):continue
            amount=D(r[field].lstrip("'"))
            if multiplier and signed*multiplier==amount:kind='明确量纲且对应'
            elif not multiplier and signed==amount:kind='原数相同，未取到单位'
            else:kind='表头或数字复核'
            hints.append([field,i+1,j+1,k,num,multiplier,kind])
    return hints
def evidence(p,r):
    raw=p.read_bytes()
    direct={}
    if b'ix:nonfraction' in raw.lower():
        try:meta,values=extract(p,r['CIK'],r['期末'])
        except (ET.ParseError,ValueError,KeyError):return '内嵌文本需专门复核',[],{}
        direct=dict(meta=meta,values=values)
        if not meta.get('DocumentType')==['10-K'] or not meta.get('DocumentFiscalPeriodFocus')==['FY']:return '原报标签待核',[],direct
        for k,f,d in [('Assets','资产USD',''),('GrossProfit','毛利USD',r['起日'])]:
            v={(s,D(x)) for s,x,*_ in values.get(k,[])}
            if not v:return '内嵌直接字段未齐',[],direct
            if v!={(d,D(r[f].lstrip("'")))}:return '内嵌金额或期间冲突',[],direct
        return ('内嵌两项一致' if meta.get('DocumentFiscalYearFocus')==[r['SEC年度']] else '内嵌两项一致，财年标记待核'),[],direct
    hints=printed(p,r)
    fields={x[0] for x in hints if x[-1]=='明确量纲且对应'}
    return ('原表两项及单位对应' if len(fields)==2 else '原表单位或行待核'),hints,direct

def run(receipt,sig):
    task_check()
    pins={}
    bind(receipt,sig,pins)
    bind(PKG,'566db93f3d41848e1c536beb24ca6c7d08444934f5632c1732d430e2f2c81265',pins)
    for n,h in read(PKG)['files'].items():bind(FS/n,h,pins)
    current=read(receipt)
    pack={r['申报编号']:r for r in rows(FS/'季包逐份.csv')}
    files=current['got']
    keys={r['原件路径']:r for r in schedule() if int(r['优先级'])<=2}
    check(set(files)<=keys.keys() and len(keys)==106 and not current['returns_read'],'scope')
    dest=ARCH/('逐份复核-'+sha(CODE)[:12]+'-'+sig[:8])
    guard(dest,3<<30)
    out=['idx 代码 申报编号 优先级 季包结论 申报主件 收件时间 来源'.split()]
    detail=['申报编号 代码 字段 表序 行序 标题 首列文本 明示倍数 线索'.split()]
    inline={}
    for rel,r in keys.items():
        acc=r['申报编号']
        if rel in files:
            check(verify_doc(rel)==files[rel],rel)
            status,marks,tags=evidence(RAW/rel,r)
            if tags:inline[acc]=tags
            detail.extend([[acc,r['代码'],*line] for line in marks])
        else:status='原报未取得'
        out.append([r['idx'],r['代码'],acc,r['优先级'],pack[acc]['结论'],status,files.get(rel,{}).get('at',''),
                    'https://www.sec.gov/Archives/edgar/data/'+rel])
    with TemporaryDirectory(dir=ARCH) as tmp:
        td=Path(tmp)
        csvfile(td/'原表定位.csv',detail)
        csvfile(td/'重点原报.csv',out)
        write(td/'内嵌金额.json',inline)
        result=dict(code=sha(CODE),extract=sha(CODE.with_name('annual_period_v321.py')),pins=pins,
          files={p.name:sha(p) for p in td.iterdir()},summary=dict(Counter(r[5] for r in out[1:])),formal=False,returns_read=False,
          scope='原件后补。旧式表只按报表标题、年份、明示单位及首个金额定位，行未识别不能推定金额错误。多版本、日期、主体及可用时间另核。')
        page=dest/'证据.json'
        write(td/page.name,result)
        if not dest.exists():td.rename(dest)
        check(read(page)==result and all(sha(dest/k)==v for k,v in result['files'].items()),'readback')
        record('05',page)
        print(page,sha(page),result['summary'])
CODE=Path(__file__).resolve()
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run(ARCH/sys.argv[1],sys.argv[2])

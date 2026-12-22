from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from html.parser import HTMLParser
from collections import defaultdict,Counter
import html
def norm(s):return ' '.join(s.replace('\u200b','').replace('\ufeff','').split())
def compact(s):return re.sub(r'\s+','',norm(s)).lower()
class Cover(HTMLParser):
    def __init__(self):
        super().__init__();self.stack=[];self.hide=0;self.out=[];self.rowid=0
    def handle_starttag(self,tag,a):
        if tag in ('ix:header','ix:hidden','script','style'):self.hide+=1
        if self.hide:return
        if tag=='tr':
            self.rowid+=1;self.stack.append([self.rowid,[],False])
        if tag in ('th','td') and self.stack:
            self.stack[-1][1].append([]);self.stack[-1][2]=True
    def handle_data(self,d):
        if not self.hide and self.stack and self.stack[-1][2]:self.stack[-1][1][-1].append(d)
    def handle_endtag(self,tag):
        if tag in ('ix:header','ix:hidden','script','style'):self.hide-=1;return
        if self.hide or not self.stack:return
        if tag in ('th','td'):self.stack[-1][2]=False
        if tag=='tr':
            n,cols,_=self.stack.pop()
            cells=[norm(' '.join(s)) for s in cols]
            self.out.append((n,[s for s in cells if s]))
def table(p,sym):
    text=p.read_text(errors='strict')
    x=Cover();x.feed(text);x.close()
    check(not x.hide,'隐藏标签')
    raw=rows(p);out=[]
    for no,cells in x.out:
        if no>100:continue
        for j,cell in enumerate(cells):
            if norm(cell)!=sym or not j or j+1>=len(cells):continue
            title=' '.join(cells[:j]);market=' '.join(cells[j+1:])
            if not re.search(r'Nasdaq|NYSE|New York Stock|Chicago Stock|American Stock|Boston Stock',market,re.I):continue
            if not re.search(r'stock|share|unit|warrant|right',title,re.I):continue
            total=compact(' '.join(cells))
            path=[i for i,r in enumerate(raw[:120],1) if total==compact(r)]
            out.append(dict(index=no,cells=cells,title=title,market=market,raw_lines=path))
    return out
from sec_unit_batch import REPORT as R
from sec_unit_history import ROOT,PACKAGE,RECEIPT,lookup,fetch,ZipFile
from collections import Counter
from sec_dates_overlap import REPORT as D
from research_gp_clock import inputs
DEST=OUT/'样本封面回验'
REPORT=DEST/'市场股类原件回查.json'
POLICY=dict(BASE,目标='核查组合证券与市场冲突样本，复核日期差异到月末的实际影响。',
 范围='30包的44条单位样本、10条对照与35条市场疑点，以及旧模型比受理更早的实际依赖。',
 输入='申报目录、当期文件、两份研究核查清单与旧月末引用。',
 判断规则='保留代码内部空白。封面同一行精确代码、证券名称、市场同时出现，由另一种解析方式重读。多行异类、缺行和标签冲突分别保留。日期按UTC逐项关联。',
 业务边界='仅用于定位原件，不能单凭一行认定可交易区间或供应商历史到达时间。样本不可外推。',
 输出='可回溯封面行、原始标签、双重匹配、日期引用和待核状态。',
 独立验收='交叉检查逐行解析与文本解析、同码异类、同公司不同期间与历史申报引用。')
def init(db):
    check(sha(R)=='160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe' and sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'范围')
    check(sha(D)=='93387c924e79bd37b7920a2842bc26d74cf8a46655f52419c0638408c4817453','日期')
    _,ref,pins=inputs()
    pins.update({str(p):sha(p) for p in (R,D,PACKAGE,RECEIPT)})
    db.execute("set timezone='UTC'")
    db.read_parquet(ref).create_view('vf')
    for src,k,v in [(R,'交易所冲突','m'),(R,'核查样本','u'),(D,'跨期影响','x0')]:
        p=src.parent/(k+'.parquet');check(sha(p)==read(src)['files'][p.name],'证据')
        pins[str(p)]=sha(p)
        db.read_parquet(str(p)).create_view(v)
    wanted=db.execute("""select adsh,company,sym0,sample0,anchor,id,title0,venue0 from u union all
      select adsh,company,sym0,'MARKET',anchor,id,title0,venue0 from m where route0='REVIEW' order by all""").fetchall()
    keys={(a.replace('-',''),int(c)) for a,c,*_ in wanted}
    with ZipFile(PACKAGE) as z:
        files={(r[3].split('/')[1],c):r[3] for c in {x[1] for x in keys} for r in lookup(z,c) if (r[3].split('/')[1],c) in keys}
    check(len(wanted)==89 and keys==files.keys() and len(keys)==83,'样本')
    proof=[]
    for a,c,s,k,t,i,title,market in wanted:
        rel=files[a.replace('-',''),int(c)]
        p=ROOT/rel;rec=p.with_suffix(p.suffix+'.json')
        check(p.exists() and rec.exists() and read(rec)['sha256']==sha(p) and read(rec)['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'离线原件')
        for f in (p,rec):pins[str(f)]=sha(f)
        hit=table(p,s)
        kinds=set()
        for r in hit:
            z=compact(r['title'])
            if z.startswith(('unit','newunit','subunit')):kind='UNIT'
            elif 'commonstock' in z or 'ordinaryshare' in z or 'commonshare' in z:kind='SHARE'
            else:kind='OTHER'
            kinds.add(kind)
            r.update(kind=kind,exact_title=z==compact(title),components=bool(re.search('warrant|right',z)))
        state='NO_ROW' if not hit else 'UNPAIRED' if not all(r['raw_lines'] for r in hit) else 'SAME_SYMBOL_CONFLICT' if len(kinds)>1 else next(iter(kinds))+'_ROW'
        proof.append(dict(adsh=a,cik=c,symbol=s,sample=k,anchor=t,id=i,title=title,market=market,source=rel,state=state,rows=hit,eligible=False))
    return pins,proof

def assess(db,proof):
    def states(sym,k):return sorted(r['state'] for r in proof if r['symbol']==sym and r['sample']==k)
    check(states('GPAC','UNIT')==['SHARE_ROW']*2 and states('MAQC','UNIT')==['SAME_SYMBOL_CONFLICT'],'代码空格与冲突')
    check(states('QETA','UNIT')==['UNIT_ROW'] and states('QETA','ALTERNATIVE')==['SHARE_ROW'],'跨期')
    early=db.execute("""select e.adsh,e.idx,f.ticker,countif(e.referenced),countif(e.selected0),
       (min(e.cut) filter(e.referenced))::varchar,countif(e.referenced and e.cut<=e.old0)
       from x0 e join vf f on f.ordinal=e.idx where f.modeled_utc::timestamptz < e.old0 group by all order by 1,2""").fetchall()
    check(len(early)==3 and {r[2] for r in early}=={'PVBC','SRGAQ','BBGI'} and all(r[3]>0 and r[-1]==0 for r in early),'实际引用')
    return dict(records=len(proof),documents=len({r['source'] for r in proof}),
        classes=dict(Counter(r['sample']+'/'+r['state'] for r in proof)),early=[list(r) for r in early])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,proof=init(db);stats=assess(db,proof)
        files={}
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,proof=proof,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()

"""05. Legacy issuer XML named by the archived SEC data set; no unit guessing."""
from fy_documents_v321 import ARCH,schedule,RAW,FS,PKG,task_check,check,sha,guard,read,write,record,csvfile,rows,bind,external_output_lock,M,Path,ET,D,Counter,TemporaryDirectory
from center import now
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
import time,os,sys,re,hashlib,json
from datetime import date
DOC=ARCH/'逐份复核-5140f14f4013-ddc57a2c'
CODE=Path(__file__).resolve()
OUT=DOC/('结构原件-'+sha(CODE)[:12])
def receive(p,online):
    guard(p,3<<30)
    meta=p.with_suffix('.xml.json')
    url='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW))
    if not p.exists() and online:
        check(not meta.exists() and p.parent.is_dir() and p.resolve().is_relative_to(RAW.resolve()),'path')
        time.sleep(.7)
        with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=35) as r:
            b=r.read(30<<20)
            check(r.status==200 and r.geturl()==url and 2000<len(b)<30<<20 and int(r.headers.get('Content-Length',len(b)))==len(b)
                and ET.fromstring(b).tag=='{http://www.xbrl.org/2003/instance}xbrl','XBRL')
        with TemporaryDirectory(dir=p.parent) as tmp:
            f=Path(tmp)/p.name
            with f.open('xb') as w:
                w.write(b)
                w.flush()
                os.fsync(w.fileno())
            write(meta,dict(url=url,at=now(),bytes=len(b),sha256=sha(f)))
            f.rename(p)
    if not p.exists():return
    info=read(meta)
    check(sha(p)==info['sha256'] and info['url']==url and info['bytes']==p.stat().st_size,'cache')
    return info
def parse(p,r):
    root=ET.parse(p).getroot()
    unit={u.get('id') for u in root.findall('{*}unit') if len(u)==1 and u.findtext('{*}measure','').endswith(':USD')}
    dates={}
    for c in root.findall('{*}context'):
        if c.find('.//{*}segment') is not None or c.find('.//{*}scenario') is not None:continue
        if int(c.findtext('.//{*}identifier','0'))!=int(r['CIK']):continue
        if (c.findtext('.//{*}instant') or c.findtext('.//{*}endDate'))==r['期末']:
            dates[c.get('id')]=c.findtext('.//{*}startDate','')
    result={}
    for name in ['GrossProfit','Assets','DocumentFiscalYearFocus','DocumentFiscalPeriodFocus','DocumentPeriodEndDate','DocumentType']:
        vals=[]
        for x in root.findall('{*}'+name):
            ref=x.get('contextRef')
            if ref not in dates or not x.text:continue
            if name in ('Assets','GrossProfit'):
                if '/us-gaap/' not in x.tag or x.get('unitRef') not in unit:continue
                if dates[ref]!=('' if name=='Assets' else r['起日']):continue
            elif '/dei/' not in x.tag:continue
            vals.append([x.text.strip(),x.get('unitRef',''),ref,x.get('decimals','')])
        result[name]=vals
    def content(k):return {v[0] for v in result[k]}
    if not all(content(k)=={v} for k,v in [('DocumentPeriodEndDate',r['期末']),('DocumentType','10-K'),('DocumentFiscalPeriodFocus','FY')]):
        return '原报期间待核',result
    for k,field in [('Assets','资产USD'),('GrossProfit','毛利USD')]:
        if not content(k):return '缺标准金额',result
        if {D(x) for x in content(k)}!={D(r[field].lstrip("'"))}:return '原报金额冲突',result
    return ('两项直接金额对应' if content('DocumentFiscalYearFocus')=={r['SEC年度']} else '金额相符，财年不同'),result
def run(online):
    task_check()
    pins={}
    for p,h in [(DOC/'证据.json','f4422a75f1f22fb3776211d535acc3d5ad82b9254208cca75faa75216368bd8d'),(PKG,'566db93f3d41848e1c536beb24ca6c7d08444934f5632c1732d430e2f2c81265')]:
        bind(p,h,pins)
        for n,v in read(p)['files'].items():bind(p.parent/n,v,pins)
    people={r['申报编号']:r for r in schedule()}
    files={r['申报编号']:r['归档实例'] for r in rows(FS/'季包逐份.csv')}
    data=['申报编号 代码 状态 原件 实际收件'.split()]
    raw={}
    for v in rows(DOC/'重点原报.csv'):
        if v['申报主件']!='原表单位或行待核':continue
        acc=v['申报编号']
        r=people[acc]
        name=files[acc]
        check(re.fullmatch(r'[\w.-]+\.xml',name) and name not in ('..','.'),'instance')
        p=(RAW/r['原件路径']).with_name(name)
        root='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW))
        try:info=receive(p,online)
        except (HTTPError,URLError,TimeoutError,ET.ParseError,ValueError) as exc:
            error=str(getattr(exc,'code',type(exc).__name__))
            print(v['代码'],error,flush=True)
            data.append([acc,r['代码'],error,root,''])
            if error in ('403','429'):online=False
            continue
        if not info:
            data.append([acc,r['代码'],'未取得',root,''])
            continue
        bind(p,info['sha256'],pins)
        pins[str(p.with_suffix('.xml.json'))]=sha(p.with_suffix('.xml.json'))
        status,raw[acc]=parse(p,r)
        data.append([acc,r['代码'],status,root,info['at']])
        if len(raw)%5==0:print('XML',len(raw),flush=True)
    check(len(data)==26,'scope')
    sig=hashlib.sha256(json.dumps(data,sort_keys=True).encode()).hexdigest()[:12]
    dest=OUT/('结果-'+sig)
    OUT.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        csvfile(td/'旧报重核.csv',data)
        write(td/'原报数值.json',raw)
        summary=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},summary=dict(Counter(r[2] for r in data[1:])),
          returns_read=False,formal=False,scope='仅用归档实例指向原始申报包。明确的美元、相同主体和期间、非分部金额。后补收件不回填。')
        report=dest/'重核.json'
        write(td/report.name,summary)
        if not dest.exists():td.rename(dest)
        check(read(report)==summary and all(sha(dest/k)==v for k,v in summary['files'].items()),'readback')
        record('05',report)
        print(report,sha(report),summary['summary'])
if __name__=='__main__':
    guard(OUT,3<<30)
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):run('--fetch' in sys.argv[1:])

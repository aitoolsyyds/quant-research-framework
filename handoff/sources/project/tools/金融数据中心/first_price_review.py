"""Independently refetch local FINRA lines by physical position and inspect the removed Nasdaq instrument."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import csv,io,json,subprocess,sys,zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK,SNAP
from first_price_tape import OUT as TAPE,POLICY as BASE
from event_tape import ROOT,HEAD,URL
from sec_snapshot import PACKAGE,RECEIPT
from symbol_sources import archives
from key_clock_price_check import OUT as PRICE
from normalize import connect
from kibot_reference import inventory,LEDGER

SCRIPT=Path(__file__)
OUT=WORK/'首价监管独立回查'/sha(SCRIPT)[:16]/TAPE.name
PLAN_ID='17193da401d9bfb793f0b4eb6023743f4ae745488f3cc0a1486293ccee271093'
PROBES=WORK/'首价边界供应商查询'/V
POLICY=dict(BASE,目标='逐份重新解析报送文件。对消失主档反查 SEC 证书、申报时点、报送、历史证券与 API 对照。',
  判断规则='源文件日期和代码字节精确匹配。只有同时具备发行人、证券、市场及该日监管支持才将首日报价列为应有缺失。未获原始证券价格不补齐。',
  独立验收='以不同解析实现核对所有监管日报的明细、合计行与缺席项。用申报索引和 PDF 原件核对证书，按观察日、判定日分别查验。',
  输入='取件计划及逐份回执，独立目录、SEC 的 Nasdaq 函件、当期与归档主档和行动原件，供应商范围查询及对照，Kibot 已有清单。')

def replay(stage):
    source=TAPE/('分段'+str(stage)+'.json')
    cfg=read(TAPE/'计划.json')
    receipt=read(source)
    queue={k:r for k,r in cfg['tasks'].items() if r['stage']==stage}
    check(sha(TAPE/'计划.json')==PLAN_ID==receipt['binding'] and set(queue)==set(receipt['refs'])
          and cfg['program']==sha(SCRIPT.with_name('first_price_tape.py')),'冻结监管队列')
    matches={};files={};total=0
    for key,job in queue.items():
        proof=TAPE/'逐日'/(key+'.json')
        row=read(proof)
        day=job['day'].replace('-','')
        f=ROOT/(job['feed']+'shvol'+day+'.txt')
        m=f.with_suffix('.json')
        meta=read(m)
        check(sha(proof)==receipt['refs'][key] and row['key']==key and row['binding']==PLAN_ID and
              meta==row['meta']['source'] and str(f)==meta['path'] and sha(m)==row['meta']['meta'] and
              sha(f)==meta['sha256'] and meta['url']==URL+f.name,'报送原件')
        lines=f.read_bytes().splitlines()
        check(lines[0].decode().split('|')==HEAD and int(lines[-1])==len(lines)-2==row['meta']['lines'],'数目')
        hits=dict.fromkeys(job['aliases'])
        seen=set()
        for i,raw in enumerate(lines[1:-1],2):
            d,t,a,b,c,venue=raw.split(b'|')
            check(d==day.encode() and t not in seen and t and venue and (venue==b'O')==(job['feed']=='FORF')
                  and all(v.replace(b'.',b'',1).isdigit() for v in (a,b,c)),'监管原行')
            seen.add(t)
            name=t.decode('ascii')
            if name in hits:
                hits[name]=dict(line=i,raw=raw.decode().split('|'),positive=Decimal(c.decode())>0)
        check(hits==row['hits'],'逐行异议 '+key)
        total+=len(seen)
        files[key]=sha(proof)
        matches[key]={t:v['line'] if v and v['positive'] else 0 if v else None for t,v in hits.items()}
    return dict(stage=stage,source=sha(source),files=files,matches=matches,rows=total)

def certificates():
    check(sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','原申报索引')
    with zipfile.ZipFile(PACKAGE) as z:
        profile=json.loads(z.read('CIK0001558924.json'))
    recent=profile['filings']['recent']
    check(int(profile['cik'])==1558924 and any(n['name']=='PEAK FINTECH GROUP INC.' for n in profile['formerNames']),'主体')
    pdf=Path('/opt/homebrew/bin/pdftotext')
    parts={}
    for acc,date,phrases in [
        ('0001354457-21-001020','2021-09-08',['September 8, 2021','Peak Fintech Group Inc.','Common Stock, no par value','approved by the Exchange']),
        ('0001354457-21-001087','2021-09-28',['September 28, 2021','Peak Fintech Group Inc.','trading on the Nasdaq Capital Market on September 9, 2021',
          'halted trading of the Security on September 20, 2021','withdraw our earlier certification'])]:
        i=recent['accessionNumber'].index(acc)
        ref={k:recent[k][i] for k in ('filingDate','acceptanceDateTime','primaryDocument','form','fileNumber')}
        check(ref['filingDate']==date and ref['form']=='CERT' and ref['acceptanceDateTime'].startswith(date),'申报时点')
        rel=acc.replace('-','')+'/'+ref['primaryDocument']
        path=ROOT/('SEC-1558924-'+rel.replace('/','-'))
        meta=read(path.with_suffix('.json'))
        check(meta['url']=='https://www.sec.gov/Archives/edgar/data/1558924/'+rel
              and str(path)==meta['path'] and path.read_bytes().startswith(b'%PDF-') and sha(path)==meta['sha256'],'原件')
        offsets={}
        for layout in ('-layout','-raw'):
            text=' '.join(subprocess.check_output([str(pdf),layout,str(path),'-'],text=True).split())
            offsets[layout]=[text.index(phrase) for phrase in phrases]
        parts[acc]=dict(index=i,source=meta,document=ref,anchors=offsets)
    return dict(package=sha(RECEIPT),docs=parts,pdf_tool=sha(pdf))

def removed(hits):
    dates=sorted(k[:10] for k in hits if k.endswith('CNMS'))
    check(len(dates)==18 and {k[:10] for k in hits if k.endswith('FORF')}==set(dates),'窗口')
    nms=[d for d in dates if hits[d+'CNMS']['TNT']]
    otc=[d for d in dates if hits[d+'FORF']['PKKFF']]
    check(nms==dates[1:9] and nms[0]=='2021-09-09' and nms[-1]=='2021-09-20' and
          otc==['2021-09-08','2021-09-30','2021-10-01'],'报送边界')
    origins={}
    for t in ('actions','tickers'):
        for label,item in archives(t).items():
            p=Path(item['path'])
            check(sha(p)==item['digest'],'来源')
            keep=[]
            with zipfile.ZipFile(p) as z:
                member,=z.namelist()
                with io.TextIOWrapper(z.open(member),encoding='utf-8-sig',newline='') as stream:
                    records=csv.DictReader(stream,strict=True)
                    check(records.fieldnames==read(SNAP)[t]['fields'],'字段')
                    for i,row in enumerate(records,1):
                        if row['ticker']=='TNT' or row.get('contraticker')=='TNT' or row.get('permaticker')=='636144':
                            keep.append([i,row])
            origins[t+'_'+label]=dict(source=item,rows=keep)
            check(bool(keep)==(label=='base'),'未知版本')
    equity,=[r for i,r in origins['tickers_base']['rows'] if r['table']=='stocks']
    check(equity['ticker']=='TNT' and equity['name']=='PEAK FINTECH GROUP INC' and equity['permaticker']=='636144'
          and equity['exchange']=='NASDAQ' and equity['secfilings'].endswith('CIK=0001558924') and
          equity['relatedtickers']=='PKKFF' and equity['firstpricedate']=='2021-09-10','旧主档')
    api={}
    for name in ('TNT','PKKFF','AAPL'):
        p=PROBES/(name+'.json')
        m=read(p)
        check(m['params']==dict(ticker=name,**{'from':dates[0],'to':dates[-1]},format='json') and
              m['count']==len(m['rows']) and m['binding']==PLAN_ID and m['table']=='stocks' and
              sorted(r['date'] for r in m['rows'] if r['ticker']==name)==(dates if name=='AAPL' else []),'接口对照')
        api[name]=dict(source=sha(p),count=m['count'],at=m['at'])
    old=read(PRICE/'范围.json')
    check(sha(Path(old['price']))==old['price_hash'] and all(sha(Path(p))==h for p,h in old['files']['stocks'].items()),'价格档案')
    with connect() as db:
        def trace(paths):
            return [list(r) for r in db.execute("""select ticker,date,volume from read_parquet(?,hive_partitioning=false)
              where ticker in ('TNT','PKKFF') and date between ? and ? order by date,ticker""",[paths,dates[0],dates[-1]]).fetchall()]
        legacy=trace(old['price'])
        current=trace(list(old['files']['stocks']))
    check([r[:2] for r in legacy]==[['TNT',d] for d in dates[2:10]] and not current,'行情冲突')
    kb={k:[t for t in ('TNT','PKKFF') if t in v] for k,v in inventory().items()}
    check(not any(kb.values()),'发现独立报价须重新核实')
    return dict(official=certificates(),master_action=origins,provider=api,reference=dict(index=sha(LEDGER),matches=kb),
        cnms=nms,forf=otc,legacy=legacy,current=current,identity='SHARADAR:636144',cik='0001558924',
        missing_in_both=[d for d in nms if d not in {r[1] for r in legacy}],missing_in_current=nms,
        outside_halt=[r[1] for r in legacy if r[1]>'2021-09-20'],
        findings=['G 首个有交易所证书及报送支持的交易日 2021-09-09，旧版与新版本地均无报价。新版另缺相同窗口其余七个交易日。',
            'E 旧版上市日与证书存在差异，停牌后 9 月 21 日报价需查成交性质。不能从停牌日期推断当日全天不可交易。',
            'D 不将 PKKFF 与 TNT 价格拼接。证书撤回、停牌、退市、首次可见时刻分开。原始价格和复权依据尚缺，不猜补。'])

def run(n):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    result=replay(n)
    if n==1:result['removed']=removed(result['matches'])
    file=OUT/('独立核对'+str(n)+'.json')
    print(file,save_new(file,dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
          queue=PLAN_ID,eligible=False,corrected=0,**result)),result['rows'],len(result['files']),flush=True)
if __name__=='__main__':
    with external_output_lock(M/'首价监管回读.lock'):
        for n in sys.argv[1:] or ['1','2','3']:
            check(n in ('1','2','3'),'段号')
            run(int(n))

"""Independent raw-record checks for retrospective 07T securities. No eligibility changes."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter,defaultdict
from fractions import Fraction as F
from html import escape,unescape
from zipfile import ZipFile
import re,sys,csv

from center import M,sha,read,check,write,guard,external_output_lock
from registration_pool_v32 import OUT as PRIOR,REPORT as SOURCE,PINS,NOTES,SWITCH
from registration_v32 import REPORT as DIRECT,read_rows,RAW,verify_doc,fetch,PACKAGE,filings
from trial_v32 import TARGET,record,task_check,clock,csvfile,SRC
from verify_long_trial_v32 import validate
from verify_trial_v32 import rows,scores
from title_hold_v32 import OUT as HELD
from review_amounts import clean
HERE=Path(__file__).resolve()
OUT=PRIOR/('席位核实-'+sha(HERE)[:12])
REPORT=OUT/'独立核实.json'
BOUND='20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122'

def originals(details,download):
    cases=[r for r in details if r['代码'] in ('NATR','GYRO')]
    check(len(cases)==10,'filing cases')
    data={}
    with ZipFile(PACKAGE) as z:
        for ci in {r['CIK'] for r in cases}:
            idx={a[0]:a for a in filings(z,ci,('8-K','10-Q'))}
            for r in [x for x in cases if x['CIK']==ci]:
                a=idx[r['申报号']]
                check(a[5]==r['SEC受理UTC'] and a[1]==r['表单'],'index')
                rel=str(int(ci))+'/'+a[0].replace('-','')+'/'+a[6]
                p=RAW/rel
                if not p.exists():
                    check(download and not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists(),'missing')
                    guard(p,2<<30)
                    fetch(rel)
                rc=verify_doc(rel)
                h=p.read_text()
                n,c=next((n,c) for n,c in read_rows(h) if c[1]==r['代码'])
                check('nasdaq' in c[2].lower() and c[0].replace(' ','')==r['证券标题'].replace(' ',''),'printed security')
                if r['代码']=='GYRO':check('Limited Liability Company' in c[0],'LLC')
                if r['代码']=='NATR':
                    check(c[0]=='Common Stock, no par value','title')
                    if a[0]=='0001628280-26-054387':
                        check(not r['交易所'] and 'dei:SecurityExchangeName' not in h,'printed vs tagged')
                data[a[0]]=dict(relative=rel,rc=rc,row=n,cells=c)
    return data

def verify_rows(details):
    count=0
    for month in PINS:
        expected={}
        refs={}
        for v in details:
            if v['月份']!=month:continue
            key=tuple(map(int,v['txt行'].split(',')))
            check(key not in expected,'distinct row ids')
            expected[key]=v
            for n in key:
                check(n not in refs,'shared row')
                refs[n]=key
        got=defaultdict(dict)
        with ZipFile(NOTES/month/'原包.zip') as z,z.open('txt.tsv') as f:
            fields=f.readline().decode('utf-8-sig').strip().split('\t')
            for i,b in enumerate(f,2):
                if i not in refs:continue
                key=refs[i]
                v=expected[key]
                x=dict(zip(fields,b.decode().rstrip('\r\n').split('\t'),strict=True))
                check(x['adsh']==v['申报号'] and x['context']==v['上下文'],'reference')
                got[key].setdefault(x['tag'],[]).append(x['value'])
        check(got.keys()==expected.keys(),'row coverage')
        for key,v in expected.items():
            for name,title in [('TradingSymbol','代码'),('Security12bTitle','证券标题'),('SecurityExchangeName','交易所')]:
                if v['组合']=='TRIPLE':check(got[key][name]==[v[title]],'single tags')
                else:check(max(got[key].get(name,['']))==v[title],'reported tag')
        count+=len(expected)
    check(count==len(details)==15206,'context coverage')
    return count

def audit_primary():
    doc=read(DIRECT)
    captured=0
    for t,b in doc['records'].items():
        check(verify_doc(b['path'])==b['receipt'],'receipt')
        h=(RAW/b['path']).read_text()
        # Independent procedure: visible table row instead of inline XBRL fields.
        present=[]
        for n,row in enumerate(re.findall(r'(?is)<tr\b.*?</tr\s*>',h),1):
            text=' '.join(unescape(re.sub('<[^>]+>',' ',row)).replace('\u200b',' ').split())
            if re.search(r'(?<![A-Z0-9])'+t+r'(?![A-Z0-9])',text) and 'nasdaq' in text.lower():
                present.append((n,text))
        check(present,'printed code and exchange '+t)
        if not b['contexts']:check(t=='MARPS' and 'Units of Beneficial Interest' in present[0][1],'non XML cover')
        for v in b['contexts']:
            words=re.sub('[^a-z]','',v['title'].lower())[:16]
            check(any(words in re.sub('[^a-z]','',text.lower()) for n,text in present),'visible title '+t)
        captured+=1
    check(captured==46,'all primary')
    return captured

def gyro_case():
    f,=TARGET.glob('2026-12-15-short-*')
    base={r['永久ID']:r for r in rows(f/'输入明细.csv')}
    result={}
    for key in ('roc10_trend','roc10_reversal'):
        board=rows(HELD/(key+'.csv'))
        check(len(board)==2636 and sum(r['代码']=='GYRO' and bool(r['名次']) for r in board)==1,'gyro')
        quotes={r['永久ID']:base[r['永久ID']] for r in board if r['名次'] and r['代码']!='GYRO'}
        raw={s:F(q['2026-12-15'])/F(q['2026-12-01']) for s,q in quotes.items()}
        pct=scores({s:v if key=='roc10_trend' else -v for s,v in raw.items()})
        best=sorted(pct,key=lambda s:(-pct[s],s))[:20]
        check(best==[r['永久ID'] for r in board[:20]],'top changed')
        result[key]=dict(scored=len(quotes),held=2636-len(quotes),same_top20=True)
    return result

def seats(doc,details,extra):
    population=rows(PRIOR/'全池登记线索.csv')
    top=rows(PRIOR/'前20登记依据.csv')
    allkeys={(r['信号日'],r['永久ID']):r for r in population}
    check(len(population)==len(allkeys)==5283,'pool')
    links=defaultdict(list)
    for r in details:links[r['申报号'],r['CIK'],r['代码']].append(r)
    results=[]
    actual=set()
    for folder in sorted(TARGET.glob('2026-*-*')):
        if not (folder/'manifest.json').is_file() or str(folder/'manifest.json') not in doc['inputs']:continue
        d=read(folder/'manifest.json')
        snap=read(SRC/(d['line']+'.json'))
        source=next(Path(k) for k in snap['sources'] if k.endswith('/nasdaqlisted.txt'))
        with source.open(encoding='utf-8-sig') as f:
            directory={r['Symbol']:r for r in csv.DictReader(f,delimiter='|')}
        for row in rows(folder/'输入明细.csv'):
            key=d['signal'],row['永久ID']
            check(allkeys[key]['代码']==row['代码'] and directory[row['代码']]['Security Name']==allkeys[key]['交易所名称'],'id')
            actual.add(key)
        for name,v in d['boards'].items():
            case=sorted([r for r in top if r['榜单']==v['name']],key=lambda r:int(r['名次']))
            check([a['代码'] for a in case]==v['top'],'seats')
            for n,r in enumerate(case,1):
                t=r['代码']
                status=directory[t]['Financial Status']
                check(status in ('N','D','E') and r['名次']==str(n) and r['信号日']==d['signal'],'status')
                check(all(r[k]==w for k,w in allkeys[d['signal'],r['永久ID']].items()),'row')
                check(clock(r['SEC受理UTC'])<=clock(d['cutoff']),'acceptance')
                source_type='SEC 同一上下文'
                if r['对应申报号']==SWITCH:
                    check(t=='NXAT' and r['CIK']=='0002000756','ticker change')
                    source_type='普通股换码公告'
                else:
                    group=links[r['对应申报号'],r['CIK'],t]
                    check(any(x['组合']=='TRIPLE' and x['主体']=='AGREE' and x['时间匹配']=='1'
                      and x['交易所']=='NASDAQ' and x['SEC受理UTC']==r['SEC受理UTC']
                      and x['证券标题']==r['可核对登记中的最近标题'] for x in group),'evidence')
                    if t=='NATR':
                        check('0001628280-26-054387' in extra,'printed cover')
                        source_type='月包缺项，另核五份原件'
                    else:check(r['四个月登记复核']=='普通股标题','noncommon '+t)
                results.append([r['榜单'],n,t,status,{'N':'目录状态正常','D':'未满足持续上市要求','E':'未按期提交申报'}[status],
                    r['信号日'],r['目录记录'],r['永久ID'],r['CIK'],source_type,r['可核对登记中的最近标题'],r['对应申报号'],
                    r['SEC受理UTC'],r['补充证据收件UTC'],r['申报链接'],'仅供历史核对，不代表当时到达、连续上市、可交易或有效推荐'])
    check(len(results)==100 and actual==allkeys.keys(),'scope')
    return results

def view(data):
    result=[]
    for name in dict.fromkeys(r[0] for r in data):
        items=[r for r in data if r[0]==name]
        result.append('<h2>'+escape(name)+'　'+items[0][5]+'</h2><div><table><tr><th>名次</th><th>代码</th><th>状态</th><th>核对方式</th><th>申报标题或依据</th><th>SEC 原件</th></tr>')
        for r in items:
            style=' class="alert"' if r[3]!='N' else ''
            check(r[14].startswith('https://www.sec.gov/Archives/edgar/data/'),'filing link')
            result.append('<tr'+style+'>'+''.join('<td>'+escape(str(v))+'</td>' for v in (r[1],r[2],r[3]+' · '+r[4],r[9],r[10]))+
                          '<td><a href="'+escape(r[14])+'">'+escape(r[11])+'</a></td></tr>')
        result.append('</table></div>')
    return """<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>前 20 证券登记与状态</title>
    <style>body{font:15px/1.6 system-ui,sans-serif;background:#f4f7f6;color:#14323c;max-width:1250px;margin:auto;padding:3%}
    header,div{background:white;padding:18px;border-radius:12px}header{border-top:5px solid #136c60}h1{margin:0}a{color:#006558}
    table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}div{overflow:auto}
    td,th{text-align:left;padding:9px;min-width:4em;border-bottom:1px solid #d3e3e2}td:nth-child(3),td:nth-child(6){white-space:nowrap}
    .alert{background:#fff1db}th{background:#e0efee}</style>
    <header><h1>五榜前 20 的证券登记与状态</h1>
    <p>2026 年历史研究试排，100 个席位。橙色行提示上市要求或定期申报问题。证券名称与代码核对不代表已确认连续上市、可成交或具备预测价值。</p>
    <p>长线目录来自 11 月 27 日，短线目录来自 12 月 15 日。依据 8 至 11 月申报和补查原件，后取资料不回填原信号。NATR 在此表是股票代码。</p>
    <a href="逐席依据与风险.csv">下载逐席明细</a>　<a href="../全池登记线索.csv">全池明细</a>　<a href="../../逐股登记与疑点.csv">此前 46 只逐股核对</a>　<a href="https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs">交易所状态说明</a></header>"""+''.join(result)+'</html>'

def run(download):
    task_check()
    doc=validate(PRIOR,SOURCE.name,BOUND)
    guard(OUT,2<<30)
    details=rows(PRIOR/'逐申报明细.csv')
    extra=originals(details,download)
    contexts=verify_rows(details)
    covers=audit_primary()
    sensitivity=gyro_case()
    output=seats(doc,details,extra)
    flags=Counter(r[3] for r in output)
    summary=Counter(r[9] for r in output)
    with TemporaryDirectory(dir=PRIOR) as td:
        tmp=Path(td)/'report'
        tmp.mkdir()
        header='榜单 名次 代码 状态 交易所提示 信号日 目录时间 永久ID CIK 核对方式 证券标题 申报号 SEC受理UTC 补充证据收件UTC 申报链接 范围'.split()
        csvfile(tmp/'逐席依据与风险.csv',[header]+output)
        page=view(output)
        (tmp/'前20登记与风险.html').write_text(page)
        proof=dict(grade='C',formal=False,returns_read=False,code=sha(HERE),source=BOUND,contexts=contexts,
              direct=covers,extra=extra,gyro=sensitivity,status=dict(flags),method=dict(summary),
              unique_ids=len({r[7] for r in output}),alerts=len({r[7] for r in output if r[3]!='N'}),
              files={f.name:sha(f) for f in tmp.iterdir()},scope='核对原始行、交易所状态、席位和申报链接，不更改评级、排序或准入。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'proof')
        saved=(OUT/'前20登记与风险.html').read_text()
        check(re.findall('href="(https://www.sec.gov/Archives/[^"]+)"',saved)==[r['申报链接'] for r in rows(OUT/'逐席依据与风险.csv')],'links')
        check(saved.count('<td>')==600 and saved.count('class="alert"')==100-flags['N'],'page')
        record('03',REPORT)
        print(REPORT,sha(REPORT),flags,summary,proof['unique_ids'],proof['alerts'])
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):
        run(len(sys.argv)>1)

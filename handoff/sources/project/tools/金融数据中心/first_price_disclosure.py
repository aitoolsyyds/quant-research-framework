"""Trace disclosure wording, timing and instrument type. Keep price, tradability and eligibility unresolved."""
from pathlib import Path
from collections import Counter
from datetime import date
import re,subprocess
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from first_price_reconcile import REPORT as RECON, DOCUMENT
from first_price_filings import REPORT as INDEX
from first_price_filings_check import PROOF
from first_price_documents import OUT as DOCS, verify, target, POLICY as BASE
from symbol_documents import parse

SCRIPT=Path(__file__)
OUT=WORK/'首价发行人证据'/sha(SCRIPT)[:16]
REPORT=OUT/'逐案判定.json'
POLICY=dict(BASE,目标='核对全部已取公司申报和批准函。只在证券类别、当期代码、实际开市事件、同日两路正量和申报版本均支持时识别应有缺价。',
    判断规则='按原件的申报号与附件号逐项锁定证据，过去时须有相应证券、市场及正确日历日。预期、其他市场、直接上市、同码交接、单位证券、存托股和独立类别分别登记。附件数不符保留冲突。',
    输出='逐证券事件、披露时间、证书类别及主体、附件序号与原件定位。应有缺价仅限事后完整性检查，不能回填价格或历史可用时间。',
    独立验收='从物理原件独立读取证书、申报和时间。保留同日不同主体与前瞻措辞反例。对照次日报送、独立价格及原始资料。')
# Filing suffix is resolved only within a fixed issuer/date population. Ambiguous matches fail.
CONFIRMED={
    'ALRS':('050395','2','shares began trading on the Nasdaq Capital Market'),
    'OLB':('021647','1','common stock began trading on The NASDAQ Capital Market'),
    'DTST':('000915','7','common stock and warrants began trading on the Nasdaq Capital Market'),
    'VIVK':('001117','1','Common Stock began trading on the Nasdaq Capital Market'),
    'PROF':('007327','2','common shares commenced trading on the Nasdaq Capital Market'),
    'BAFN':('000018','2','BayFirst Financial Corp. began trading on the Nasdaq Capital Market'),
    'MNSB':('115048','1','common stock commenced trading on the Nasdaq Capital Market'),
    'BGLC':('005506','6','common stock began trading on the NASDAQ Capital Market'),
    'CMPX':('002863','1','Common Stock commenced trading on the Nasdaq Capital Market'),
    'IMCC':('002492','14','Common Shares commenced trading on NASDAQ on March 1'),
}
FORECAST={
    'AREC':('001799','4','expected to begin trading on February 15'),
    'FVCB':('057442','3','expected to begin trading on Friday'),
    'FRHC':('011329','2','expected to commence at the opening of trading'),
    'DCBO':('309574','2','expected to begin trading on The Nasdaq'),
    'SANG':('150279','2','expects its Common Shares to be listed'),
}
EXCEPTIONS={
    'BLUWU':('007395','2','Those units not separated will continue to trade','UNITS'),
    'TVACU':('034494','2','Those units not separated will continue to trade','UNITS'),
    'BATRA':('082076','1','expected to begin trading on Nasdaq under the symbols','NEXT_SESSION_CLASS'),
    'BATRK':('082076','1','expected to begin trading on Nasdaq under the symbols','NEXT_SESSION_CLASS'),
    'HUT':('122902','1','shares of New Hut Common Stock will trade','NEXT_SESSION_SUCCESSOR'),
    'RCEL':('266698','2','commenced trading of our American Depositary Shares','DEPOSITARY_RECEIPT'),
}
def issuer(name):
    s=re.sub(r'\bcorporation\b','corp',name.lower()).removeprefix('the ')
    return re.sub('[^a-z0-9]','',s)

def cert(f):
    body=' '.join(subprocess.check_output(['/opt/homebrew/bin/pdftotext','-layout',str(f),'-'],text=True).split())
    check('The Nasdaq Stock Market' in body and 'approved by the Exchange' in body,'批准函')
    name,=re.findall(r'received from (.*?) \(the "Registrant"\)',body)
    desc,=re.findall(r'for the registration of the following securit(?:y|ies):? (.*?) We further',body)
    return dict(name=name,security=desc,position=body.index(desc))

def phrase(c,rows,texts):
    sym=c['symbol']
    label='NO_CONFIRMED_TRADING_DATE'
    if sym in CONFIRMED:
        suffix,seq,anchor=CONFIRMED[sym]
        label='TRADING_CONFIRMED'
    elif sym in FORECAST:
        suffix,seq,anchor=FORECAST[sym]
        label='FORECAST'
    elif sym in EXCEPTIONS:
        suffix,seq,anchor,label=EXCEPTIONS[sym]
    else:
        return label,None
    key,=[k for k in rows if k.endswith(suffix)]
    text=texts[key][seq]
    pos=text.index(anchor)
    window=text[max(0,pos-180):pos+len(anchor)+260]
    d=c['first'] if label.startswith('NEXT_SESSION') else c['day']
    calendar=date.fromisoformat(d).strftime('%B %d, %Y').replace(' 0',' ')
    check(calendar in (text if label=='UNITS' else window),sym+'日期')
    check(sym in text or sym=='RCEL',sym+'代码')
    check('nasdaq' in window.lower(),sym+'场所')
    if label=='UNITS':
        check('separately trade' in text and sym[:-1] in text and sym[:-1]+'W' in text,'单元分拆')
    if label=='TRADING_CONFIRMED':
        check(sym in window or sym=='CMPX','交易代码距离')
    rec=rows[key]
    check(all(rec['checks'].values()),'披露原件冲突')
    return label,dict(key=key,seq=seq,position=pos,anchor=anchor,date=d,document=rec['docs'][seq],disclosed=rec['received_new_york'])

def run():
    guard(OUT,3<<30)
    check(sha(RECON)=='1bab254750917a08610d4bfad94a4b9d8c6c5c46251a3172e3176d19dfe53f1a'
          and sha(DOCUMENT)==read(RECON)['versions'][DOCUMENT.parent.name]['history']
          and sha(PROOF)=='bb7e334d54bdc2b04c580884aa2a3772fc1aa30314ffa6a32e01eaf6e6d06406'
          and read(PROOF)['source']==sha(INDEX),'输入')
    meta=read(INDEX)
    old=read(PROOF)
    info=read(DOCS/'范围.json')
    check(info['source']==sha(INDEX) and info['plan']==sha(PLAN),'取件版本')
    refs={}
    certificates={}
    headers={}
    texts={}
    for kind in ('CERT','EVENT'):
        doc=read(DOCS/(kind+'.json'))
        check(doc['binding']==sha(DOCS/'范围.json'),'文件清单')
        for k,ref in doc['docs'].items():
            row=meta['tasks'][k]
            f,url=target(row)
            check(ref==verify(f,url,row) and k not in refs,'原件')
            refs[k]=dict(**ref,url=url,accepted=row['acceptanceDateTime'])
            if kind=='CERT':
                certificates[k]=cert(f)
            else:
                headers[k],texts[k]=parse(row,ref)
    check(len(refs)==92 and refs.keys()==info['groups'].keys(),'原件数')
    observed={x['id']:x for x in read(DOCUMENT)['records']}
    cases=[]
    for c in meta['records']:
        if not c['priority']:continue
        n=c['id']
        obs=observed[n]
        check(obs['day']['states']['symbol']==obs['day']['kibot']=='POSITIVE' and not obs['prior']
              and c['symbol']==obs['symbol'] and c['day']==obs['day']['date'],'事件')
        rows={k:headers[k] for k in c['files'] if k in headers}
        problems=[k for k,v in rows.items() if not all(v['checks'].values())]
        matched=[k for k in c['files'] if k in certificates]
        corp=old['masters']['snapshot']['rows'][str(n)][2]
        same=len(matched)==1 and issuer(certificates[matched[0]]['name'])==issuer(corp)
        label,evidence=phrase(c,rows,texts)
        if problems:
            check(not evidence,'冲突')
            label='DOCUMENT_COUNT_REVIEW'
        if label=='TRADING_CONFIRMED':
            check(same and not set(c['files'])&old['changes'].keys() and c['symbol']==c['ticker']
                  and re.search('common stock|common shares',certificates[matched[0]]['security'],re.I),'共同证据')
        cases.append(dict(id=n,cik=c['cik'],symbol=c['symbol'],date=c['day'],first=c['first'],event=label,
            evidence=evidence,company=corp,certificate=matched,same_name=same,problems=problems,filings=sorted(rows),
            state='G' if label=='TRADING_CONFIRMED' else 'E' if problems or label in ('UNITS','NEXT_SESSION_CLASS','NEXT_SESSION_SUCCESSOR','DEPOSITARY_RECEIPT') else 'D',
            first_report=obs['first']['states']['symbol'],first_kibot=obs['first']['kibot'],vendor_time=None,eligible=False))
    counts=Counter(x['event'] for x in cases)
    check(len(cases)==36 and len(headers)==60 and len(certificates)==32 and counts['TRADING_CONFIRMED']==10,'覆盖')
    OUT.mkdir(parents=True,exist_ok=True)
    doc=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,scope=sha(INDEX),proof=sha(PROOF),
        helper=sha(SCRIPT.with_name('symbol_documents.py')),coverage=sha(RECON),source=sha(DOCS/'范围.json'),raw=refs,
        certificates=certificates,headers=headers,cases=cases,counts=dict(counts),eligible=False,corrected=0)
    print(REPORT,save_new(REPORT,doc),counts,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'首日披露核对.lock'):
        run()

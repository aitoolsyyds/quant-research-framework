"""Second pass for 07T. Reconcile raw SEC figures and independently rebuild the five held-pool rankings."""
from collections import Counter
from fractions import Fraction as F
from html import unescape
from pathlib import Path
import re
from center import M,check,sha,read,write,external_output_lock,ROOT
from trial_v32 import TARGET,task_check,record,LABELS
from verify_trial_v32 import rows,scores,audit
from verify_long_trial_v32 import validate,ANNUAL
from annual_primary_v32 import REPORT as PRIMARY,RAW
from title_hold_v32 import REPORT,OUT,flag

HERE=Path(__file__).resolve()
BOUND='5b8a775cfc64ae5d0ed40b2beb415028f42c1518764160c47d0573955908ea27'
PINS='c0df6a75c41b9f138cfac19d9d724959025e4e8c834a69f07936f6b33ad36531'
SAMPLE=set('ARCC ARLP AUTL BCIC BCYC CEG CGBD CMPS DHC DMLP DXR FDUS GAIN GBDC GECC GLAD GOOD GPCR IEP ILPT IMCR LOGI MARPS MDBH MFIC MMLP MREO NNDM NSLR OCSL OFS ONC OPI ORGO OXSQ PAA PAGP PSEC RAND SLRC SNDK STHO SVC TCPC WHF XNDU'.split())
def original():
    doc=read(PRIMARY)
    check(sha(PRIMARY)==PINS and all(sha(PRIMARY.parent/n)==v for n,v in doc['files'].items()),'primary proof')
    arch=PRIMARY.parents[1]
    validate(arch,'列示回读.json',doc['source'])
    candidates={v['申报编号']:v for v in rows(ANNUAL/'逐股年报核对.csv') if v['核对用推导毛利']}
    ledger=rows(arch/'年报列示核对.csv')
    check(len(ledger)==len(candidates)==169 and {r['申报编号'] for r in ledger}==candidates.keys(),'candidate set')
    top={v['原始申报'] for k in ('毛利资产比','同池等权') for v in rows(arch.parent/(k+'.csv'))[:20] if not v['原榜名次']}
    check(len(top)==10 and top=={x['申报编号'] for x in ledger if x['新增席位']},'seats')
    hit=0
    for t,item in doc['primary'].items():
        f=RAW/item['relative']
        a=candidates[item['source']]
        check(a['代码']==t and sha(f)==item['original']['sha256'],'accession')
        raw=f.read_text()
        values=[]
        for kind,group in zip(['收入','成本'],item['matches']):
            tag,_,key,_,ctx=group[0]
            m,=re.findall(r'(<ix:nonFraction\b[^>]*\bid="'+re.escape(key)+r'"[^>]*>)(.*?)</ix:nonFraction>',raw,re.S|re.I)
            fields=dict(re.findall(r'(\w+)="([^"]+)"',m[0]))
            check(fields['name']==tag and fields['contextRef']==ctx and 'sign' not in fields,'reference')
            amount=F(unescape(re.sub('<[^>]*>','',m[1])).strip().replace(',',''))*10**int(fields.get('scale',0))
            check(amount==F(a['供应商'+kind]),'amount')
            values.append(amount)
            hit+=1
        check(values[0]-values[1]==F(a['供应商毛利'].removeprefix("'")),'difference')
    check(hit==32 and len(rows(PRIMARY.parent/'较新年报锚点.csv'))==8,'coverage')
    return hit

def verify():
    task_check()
    doc=validate(OUT,REPORT.name,BOUND)
    primary=original()
    peer=next((ROOT/'05_数据与运行支撑/第八阶段独立验收').glob('20261216_143708_791080*'))
    check(sha(peer)=='50ee1a0fb77450a5a98cc9f863eddfaf4ce3f70e19102c1a68dbde338c32b4f2','peer')
    links=read(peer)['review']
    sample={p['symbol']:p['security_id'] for p in links if p['flag']!='units_only'}
    check(len(sample)==14 and sample.keys()<=SAMPLE,'partner check')
    check(not flag('Preferred Bank - Common Stock') and flag('Sample - Units') and flag('X - American Depository Shares')
          and flag('X - Common Units') and flag('X - Class A Shares representing limited partner interests')
          and not flag('Example - Class A Ordinary Shares'),'counterexamples')
    screen=[]
    results={}
    for line,item in doc['summary'].items():
        folder=TARGET/item['source']
        source=read(folder/'manifest.json')
        audit(folder,source)
        union=rows(folder/'联合清单.csv')
        suspected={x['代码']:x['永久ID'] for x in union if x['初筛状态']=='ELIGIBLE_OBSERVED' and x['代码'] in SAMPLE}
        check(len(suspected)==46 and all(suspected[t]==s for t,s in sample.items()),'suspected')
        check({v['代码']:v['永久ID'] for v in rows(OUT/'类别待核.csv') if v['信号日']==item['signal']}==suspected,'holds')
        days=source['days']
        facts={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
        for key,desc in item['boards'].items():
            board=rows(OUT/(key+'.csv'))
            old={r['永久ID']:r for r in rows(folder/(key+'.csv'))}
            valid={s for s,v in old.items() if v['名次'] and v['代码'] not in SAMPLE}
            parts=[]
            if key!='gross_profit_assets':
                x={s:(F(facts[s][days[-1]])/F(facts[s][days[0]])-1)*(-1 if key=='roc10_reversal' else 1) for s in valid}
                parts.append(scores(x))
            if key in ('gross_profit_assets','equal_weight'):
                parts.append(scores({s:F(facts[s]['毛利USD'].removeprefix("'"))/F(facts[s]['总资产USD']) for s in valid}))
            expected={s:F(sum(v[s] for v in parts),len(valid)*len(parts)) for s in valid}
            order=sorted(valid,key=lambda s:(-expected[s],s))
            check(len(board)==len(old) and {r['永久ID'] for r in board}==old.keys() and len(valid)==desc['scored'],'pool')
            for j,b in enumerate(board):
                s=b['永久ID']
                check(b['代码']==old[s]['代码'] and b['原名次']==old[s]['名次'],'identity')
                if s not in valid:
                    check(not b['名次'] and not b['百分位得分'] and b['入榜依据或未评分原因'],'not scored')
                else:
                    check(order[j]==s and int(b['名次'])==j+1 and abs(F(b['百分位得分'])-expected[s])<=F(1,10**8),'rank')
            check(rows(OUT/(key+'-Top20.csv'))==board[:20] and [b['代码'] for b in board[:20]]==source['boards'][key]['top'],'top')
            for r in board[:20]:
                screen.extend([r[k].removeprefix("'") or ('未知' if k=='参考NATR14%' else '—') for k in
                  ['名次','原名次','代码','证券名称','百分位得分','动量%' if line=='long' else 'ROC10%','毛利资产比%','参考NATR14%']])
            results[key]=[len(board),len(valid),sum(r['百分位得分']!=old[r['永久ID']]['百分位得分'] for r in board[:20])]
    page=(OUT/'五榜类别对照.html').read_text()
    anchors=re.findall(r'href="([^"]+)"',page)
    check(len(anchors)==22 and all((OUT/a).is_file() for a in anchors),'links')
    check(len(screen)==800 and screen==[unescape(v) for v in re.findall(r'<td>(.*?)</td>',page)],'display')
    result=dict(grade='C',formal=False,returns_read=False,board=BOUND,primary=PINS,peer=sha(peer),code=sha(HERE),
      review=results,primary_fields=primary,screen=len(screen),links=len(anchors),scope='按原评分池重算，名称只用于暂缓，未证明交易资格。每榜依次为初筛数、评分数、前20分数变化数。')
    proof=OUT/('原报与五榜复核-'+sha(HERE)[:12]+'.json')
    if not proof.exists():write(proof,result)
    check(read(proof)==result,'saved')
    record('03',proof)
    print(proof,sha(proof),results)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        verify()

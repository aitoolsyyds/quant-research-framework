"""07T. Reconcile the *current* 1210 annual holds with published facts. No official score edits."""
from collections import Counter,defaultdict
from datetime import date
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import json,re
from annual_scope_v32 import material,OUT as PREV,CUTOFF
from annual_check_v32 import prepare,HOLD,MATCH
from verify_long_trial_v32 import ANNUAL
from verify_trial_v32 import rows
from trial_v32 import TARGET,bind,task_check,csvfile,record,clock
from center import M,external_output_lock,guard,sha,read,write,check
NOW=TARGET/'五榜类别复核-b4daaf4bbe63'
CODE=Path(__file__).resolve()
OUT=NOW/('年报缺口-'+sha(CODE)[:12])
REPORT=OUT/'年报核对.json'
OUTSIDE={'ADVB','PARK','LMRI','AKTS','EIKN','APC'}
def table(folder,name,sig,pins):
    p=folder/name
    bind(p,sig,pins)
    d=read(p)
    check(not d['formal'] and not d['returns_read'],'research only')
    for n,h in d['files'].items():bind(folder/n,h,pins)
def load(pins):
    task_check()
    table(NOW,'逐席核对.json','f15477c7f017fe1fc41af088abf215c8da4a73153bbcf491ae79cedb92b23732',pins)
    table(ANNUAL,'年报补证.json','b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73',pins)
    table(PREV,'列示回读.json','68e052bfd99a947ae2aba99880b4fb176607116da25d5b7678aa2887155311eb',pins)
    def keyed(p):
        rs=rows(p)
        m={r['永久ID']:r for r in rs}
        check(len(m)==len(rs)==2647,p.name)
        return m
    g,m,e=[keyed(NOW/(n+'.csv')) for n in ('gross_profit_assets','momentum_12_1','equal_weight')]
    prev=keyed(ANNUAL/'逐股年报核对.csv')
    check(g.keys()==m.keys()==e.keys()==prev.keys(),'same pool')
    held={}
    for i,v in g.items():
        r=prev[i]
        check(v['代码']==r['代码']==m[i]['代码']==e[i]['代码'],'sid')
        if v['入榜依据或未评分原因']==HOLD:
            check(not v['名次'] and not e[i]['名次'] and r['原榜状态']==HOLD,'membership')
            held[i]=r
    check(len(held)==len({r['申报编号'] for r in held.values()})==1210,'holds')
    return g,m,e,held
def standard(item,concepts,field):
    period=item['reportperiod']
    matches=set()
    for f in concepts.get(field,{}).get('units',{}).get('USD',[]):
        if (f.get('form'),f.get('fp'),f.get('end'),f.get('accn'),f.get('filed'),str(f.get('fy')))!=(
                '10-K','FY',period,item['accession'],item['file_day'],item['fiscalperiod'][:4]):continue
        d=f.get('start','')
        if field=='Assets':
            if d:continue
        elif not d or not 349<=(date.fromisoformat(period)-date.fromisoformat(d)).days<=379:continue
        matches.add((d,D(f['val'])))
    check(len(matches)<=1,'ambiguous direct field')
    return next(iter(matches)) if matches else ('',None)
def run():
    pins={}
    g,m,e,held=load(pins)
    _,pool,source,ref=prepare(pins)
    cases={r['申报编号']:r for r in held.values() if r['代码'] not in OUTSIDE}
    check(len(cases)==1204,'FSDS coverage')
    subjects,lines,amounts=material(cases,pins)
    scope={r['永久ID']:r for r in rows(PREV/'年报列示核对.csv')}
    detail=['永久ID 代码 申报编号 季包 报表 行号 pre行 标签 版本 列示 num行 金额USD 标记'.split()]
    head='永久ID 代码 CIK 申报编号 截止期间 申报日 SEC接收 原包收件 季包 季包收件 sub行 规范期末 毛利状态 资产状态 供应商毛利USD 原报直接毛利USD 供应商资产USD 原报资产USD 供应商成本USD 供应商收入USD 毛利起点 毛利差异原因 资产差异原因 旧版细分 动量有值 季包直接毛利 列示毛利线索 推导范围 处理'.split()
    output=[]
    with ZipFile(source) as z:
        for sid,r in sorted(held.items()):
            x=ref[sid]
            t=r['代码']
            a=r['申报编号']
            check(a==x['accession'] and x['ticker']==t and pool[t]['security_id']==sid and
                int(r['CIK'])==x['cik'] and x['reportperiod']==r['截止期间'] and x['file_day']==r['申报日'] and
                clock(x['accepted'])<=x['facts_received']<=CUTOFF,'match key')
            for f,k in [('assets','资产'),('gp','毛利'),('cor','成本'),('revenue','收入')]:
                check(D(x[f])==D(r['供应商'+k].lstrip("'")),t+k)
            issuer=json.loads(z.read('CIK'+r['CIK'].zfill(10)+'.json'),parse_float=D)
            check(int(issuer['cik'])==x['cik'],'issuer')
            fact=issuer['facts'].get('us-gaap',{})
            start,gp=standard(x,fact,'GrossProfit')
            _,at=standard(x,fact,'Assets')
            def state(v,key,label):
                status='NO_DIRECT_CONCEPT' if v is None else 'EQUAL' if v==D(x[key]) else 'DIFFERENT'
                check(status==x['asset_status' if key=='assets' else 'gp_status']==r['原报'+label+'状态'],'fact status')
                return status,{'NO_DIRECT_CONCEPT':'未匹配同报标准字段','EQUAL':'一致','DIFFERENT':'直接金额不同'}[status]
            gs,gt=state(gp,'gp','毛利')
            ats,atxt=state(at,'assets','资产')
            quarter,n,sub,received=subjects.get(a,('',None,{},''))
            direct=set()
            hints=set()
            for line,v in lines[a]:
                tag=v['tag']
                us=v['version'].startswith('us-gaap/')
                pts=amounts[a,tag,v['version']]
                marker=''
                if tag=='GrossProfit' and us:
                    marker='标准毛利'
                    direct.update(val for _,val in pts)
                elif re.search('gross *(profit|margin|loss)',tag+' '+v['plabel'],re.I):
                    marker='标题或扩展标签待核'
                    hints.add(tag)
                if marker or re.search('revenue|cost|sales',tag+' '+v['plabel'],re.I):
                    detail.append([sid,t,a,quarter,v['report'],v['line'],line,tag,v['version'],v['plabel'],
                         '|'.join(str(i) for i,val in pts),'|'.join(str(val) for i,val in pts),marker])
            secondary=('季包无对应申报' if not quarter else '未见利润表直接金额' if not direct else
                '标准金额对应' if direct=={gp} else '直接行需复核')
            derived=''
            if r['年报补证']==MATCH:
                old=scope[sid]
                check(a==old['申报编号'] and D(x['revenue'])-D(x['cor'])==D(x['gp']) and gs=='NO_DIRECT_CONCEPT' and ats=='EQUAL','derived')
                derived=old['范围线索']
            disposition=('原报资产待核' if ats!='EQUAL' else '直接毛利金额冲突' if gs=='DIFFERENT' else
             '列示范围待核' if direct or hints else '收入减成本仅供对照' if derived else
             '零成本不推定为毛利' if D(x['cor'])==0 else '缺毛利直接依据')
            output.append([sid,t,r['CIK'],a,x['reportperiod'],x['file_day'],x['accepted'],x['facts_received'].isoformat(),
              quarter,received,n,sub.get('period',''),gs,ats,x['gp'],gp,x['assets'],at,x['cor'],x['revenue'],start,gt,atxt,
              r['年报补证'],int(bool(m[sid]['名次'])),secondary,'|'.join(sorted(hints)),derived,disposition])
    check(all(len(row)==len(head) for row in output),'columns')
    counts={head[i]:dict(Counter(r[i] for r in output)) for i in (12,13,23,25,27,28)}
    with TemporaryDirectory(dir=NOW) as tmp:
        td=Path(tmp)
        csvfile(td/'逐股缺口.csv',[head]+output)
        csvfile(td/'利润表证据.csv',detail)
        csvfile(td/'直接金额差异.csv',[head]+[r for r in output if 'DIFFERENT' in r[12:14]])
        result=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},counts=counts,hold=len(output),
          fsds=len(subjects),rows=len(detail)-1,cutoff=CUTOFF.isoformat(),grade='C',formal=False,returns_read=False,applied=0,
          scope='2026-11-30 年报直核榜，限单独标年报直接金额未对齐的证券。按申报号及原报告期查标准美元金额，季包用规范化日期。季包与 Companyfacts 同源，未见字段不证明原报未列示。推导、分项、零值未进入直核榜。')
        write(td/REPORT.name,result)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/n)==h for n,h in result['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),counts)
if __name__=='__main__':
    guard(OUT,2<<30)
    with external_output_lock(M/'V3.2.lock'):run()

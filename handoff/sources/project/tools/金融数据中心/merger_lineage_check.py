"""Compare predecessor and successor statements without assigning alternate values to the research database."""
from pathlib import Path
import re,hashlib
from collections import Counter,defaultdict
from center import guard,check,V,M,read,sha,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import save_new
from normalize import connect
from merger_filings_review import REPORT as REVIEW,sources,path,clean,POLICY as BASE
from version_alias_impact import REPORT as PRIOR,corporate,scope,archives,RESTORE,STREAM
SCRIPT=Path(__file__)
OUT=WORK/'合并主体与期间差异'/sha(SCRIPT)[:16]
REPORT=OUT/'逐行证据.json'
POLICY=dict(BASE,目标='定位同一主档号内混用不同公司或不同期间的财务字段，验证滚动口径。',
 范围='MACI、BKHA旧包全部105行及EVRL、VESI新包全部101行。报告期余额、期间流量和滚动12个月分别核对。',
 判断规则='财报资产取期末语境，流量取报表明示期间，保留原表千美元、美元、括号与横线。滚动12个月按上一整年减上年相同上半年再加本期上半年。缺季度拆分不逆推单季。',
 业务边界='合并前历史可在多个会计主体出现。同值仅为交叉比对线索，不据此将经营主体与上市公司拼接。未证明原始供应商到达时间。原报与重述分列。',
 独立验收='逐份交叉检查原件列、单位、原始标签和报告期；滚动值以分期差分再相加独立复算。真实值不同于口径可比性。',
 修复边界='明确矛盾的行和依赖隔离。未确认合并后口径和实际修订生效时间不得生成唯一更正值。')
PROSPECTUS={'EVRL':'0001213900-26-106542','VESI':'0001829126-26-010292'}
TABLES={'EVRL':{169:'(unaudited) June 30, 2026 (audited) December 31, 2025 ASSETS',
 170:'Six Months Ended June 30, 2026 2025 Net Revenues',
 212:'December 31, 2025 December 31, 2024 ASSETS',
 213:'Year ended December 31, 2025 Period from January 4, 2024 to December 31, 2024 Net Revenues'},
 'VESI':{1113:'Three Months Ended June 30, 2026 2025 Revenue',1317:'2025 2024 ASSETS',1319:'2025 2024 Revenue',
 1353:'JUNE 30, 2026 DECEMBER 31, 2025 ASSETS',1355:'THREE MONTHS ENDED JUNE 30, SIX MONTHS ENDED JUNE 30, 2026 2025 2026 2025 Revenue'}}
NAMES={'total assets':'assets','net revenues':'revenue','revenue':'revenue','cost of revenues':'cor',
       'cost of goods sold':'cor','costs of goods sold':'cor','gross profit':'gp'}
def text(b):return ' '.join(clean(b).replace(chr(8203),'').split())
def extract(code,r):
    binary=path(r).read_bytes().split(b'<DOCUMENT>',2)[1]
    info={}
    for n,m in enumerate(re.finditer(rb'(?is)<table\b.*?</table>',binary)):
        if n not in TABLES[code]:continue
        tab=m[0]
        header=text(binary[max(0,m.start()-6000):m.start()])[-430:]
        check(text(tab).startswith(TABLES[code][n]) and 'pro forma' not in header.lower(),'期间 '+str(n))
        if code=='EVRL':
            check('EVERLI GLOBAL' in header.upper() and '(in thousands, except share and per share data)' in header,'单位')
        else:
            check('VESICOR' in header.upper() and 'thousand' not in header.lower(),'金额单位')
        scale=1000 if code=='EVRL' else 1
        rows={}
        for j,tr in enumerate(re.findall(rb'(?is)<tr\b.*?</tr>',tab)):
            parts=[text(td) for td in re.findall(rb'(?is)<td\b.*?</td>',tr)]
            visible=[s for s in parts if s not in ('','$',')')]
            if len(visible)<2 or visible[0].lower() not in NAMES:continue
            label=NAMES[visible[0].lower()]
            check(label not in rows,'重复表项')
            values=[]
            for v in visible[1:]:
                if v=='-':values.append(None);continue
                check(re.fullmatch(r'\(?[0-9,]+',v) and (not v.startswith('(') or label=='cor'),'文本金额')
                values.append(int(v.replace(',','').lstrip('('))*scale)
            check(len(values)==(4 if n==1355 else 2),'期间列数')
            rows[label]=dict(row=j,cells=parts,amounts=values)
        check('assets' in rows or 'revenue' in rows,'报表内容')
        info[str(n)]=dict(caption=header,columns=TABLES[code][n],scale=scale,rows=rows,hash=hashlib.sha256(tab).hexdigest())
    check(len(info)==len(TABLES[code]),'报表范围')
    return info
def fact(t,n,i):
    return {k:v['amounts'][i] for k,v in t[str(n)]['rows'].items()}

def read_pair(db,meta):
    root=RESTORE/'fundamentals'/archives('fundamentals')['base']['digest']
    prior=[]
    for part,h in read(root/'还原.json')['parts'].items():
        f=root/part/'回读.json'
        check(sha(f)==h,'差异摘要')
        if read(f)['stored']:
            p=f.parent/'旧行.parquet'
            check(sha(p)==read(f)['payload'],'原值')
            prior.append(str(p))
    delta=read(STREAM/'fundamentals.json')['changed']
    datasets=[]
    for i,(paths,symbols) in enumerate([(prior,['MACI','BKHA']),(meta['current']['fundamentals'],['EVRL','VESI'])]):
        schema=read(SNAP)['fundamentals']
        db.read_parquet(paths,hive_partitioning=False).create_view('val',replace=True)
        cursor=db.execute('select * from val where ticker in (?,?)',symbols)
        check([v[0] for v in cursor.description]==schema['fields'],'列名')
        expected={tuple(v[0]):[j,v[2+i],v[4+i]] for j,v in enumerate(delta) if v[0][0] in symbols and v[1]==('NEW_ONLY' if i else 'OLD_ONLY')}
        found={}
        for row in cursor.fetchall():
            raw=dict(zip(schema['fields'],row))
            key=tuple(raw[k] for k in schema['pk'])
            j,line,h=expected[key]
            check(key not in found and hashlib.sha256('\x1f'.join(row).encode()).hexdigest()==h,'原件')
            found[key]=dict(raw_index=j,line=line,hash=h,values={k:raw[k] for k in ['assets','revenue','cor','gp','lastupdated','fiscalperiod']})
        check(found.keys()==expected.keys(),'版本行数')
        datasets.append(found)
    return datasets

def delta(rows,other,code,alias,assets,op):
    result=[]
    for k,ref in sorted(rows.items()):
        if k[0]!=code:continue
        _,dim,day,period=k
        prev=other.get((alias,dim,day,period))
        price=ref['values']
        amount=int(price['assets']) if price['assets'] else None
        same=[acc for acc,x in assets.items() if x['value']==price['assets'] and x['period']==period]
        shifted=[acc for acc,x in assets.items() if x['value']==price['assets'] and x['period']!=period]
        ref_value=op.get(period,{}).get('assets')
        matches=ref_value is not None and ref_value==amount
        result.append(dict(key=list(k),**ref,paired_index=prev['raw_index'] if prev else None,
            predecessor_same_period=same,predecessor_other_period=shifted,operating_asset=matches,
            comparable_inputs=False,eligible=False))
    return result

def run():
    guard(OUT,3<<30)
    check(sha(REVIEW)=='56471738f1127de9aa661b88b4aaa252df2bb5c370128259dfc8886695c615ec' and
         sha(PRIOR)=='666c83d0e6d7dda42db4370677ad2f399d7f322df378a661057abb43268f67d6','证据')
    review=read(REVIEW)
    rows,refs=sources()
    for acc,r in rows.items():check(sha(path(r))==refs[acc]['digest'],'原件变化')
    meta,_=scope()
    with connect() as db:old,new=read_pair(db,meta)
    check(len(old)==105 and len(new)==101,'双向分母')
    names=corporate()
    tables={code:extract(code,rows[k]) for code,k in PROSPECTUS.items()}
    e=tables['EVRL'];v=tables['VESI']
    check(fact(e,169,1)==fact(e,212,0) and fact(v,1353,1)==fact(v,1317,0),'相同期间跨表')
    statement={'EVRL':{'2024-12-31':fact(e,212,1)|fact(e,213,1),'2025-12-31':fact(e,212,0)|fact(e,213,0),
        '2025-06-30':fact(e,170,1),'2026-06-30':fact(e,169,0)|fact(e,170,0)},
        'VESI':{'2024-12-31':fact(v,1317,1)|fact(v,1319,1),'2025-12-31':fact(v,1317,0)|fact(v,1319,0),
        '2025-06-30':fact(v,1113,1),'2026-06-30':fact(v,1353,0)}}
    for group in statement.values():
        for amounts in group.values():
            if 'gp' in amounts and amounts['cor'] is not None:
                check(amounts['gp']==amounts['revenue']-amounts['cor'],'毛利复核')
    check(fact(v,1355,1)['revenue']==fact(v,1113,1)['revenue'],'经营主体')
    lines=[];mixed=[];roll=[];gross=[];control=[]
    for code in ['EVRL','VESI']:
        oldcode=names[code]['old']
        op=statement[code]
        issuer=rows[PROSPECTUS[code]]['cik']
        assets={k:a[0] for k,a in review['assets'].items() if a and rows[k]['cik']==issuer}
        for x in delta(old,new,oldcode,code,assets,op):lines.append(x)
        for x in delta(new,old,code,oldcode,assets,op):
            lines.append(x)
            _,dim,day,period=x['key']
            values=x['values']
            if dim=='MRQ' and period=='2025-06-30':
                check(len(x['predecessor_same_period']+x['predecessor_other_period'])==1 and
                   all(str(op[period][field])==values[field] for field in ('gp','revenue')),'混合证据')
                mixed.append(dict(key=x['key'],old_asset=(x['predecessor_same_period']+x['predecessor_other_period'])[0],
                     operating_income_source=PROSPECTUS[code],duration_months=6 if code=='EVRL' else 3,flag='ISSUER_PERIOD_CONFLICT'))
            if code=='EVRL' and dim in ('MRT','ART') and period=='2026-06-30':
                if not x['operating_asset']:
                    check(dim=='ART' and x['predecessor_same_period'] and all(values[k]=='0' for k in ('revenue','cor','gp')),'滚动前身对照')
                    control.append(x['key'])
                    continue
                calc={f:op['2025-12-31'][f]-op['2025-06-30'][f]+op['2026-06-30'][f] for f in ('gp','revenue','cor')}
                check(calc['revenue']-calc['cor']==calc['gp'] and all(int(values[k])==calc[k]+op['2025-06-30'][k] for k in calc),'重叠期')
                roll.append(dict(key=x['key'],present={k:values[k] for k in calc},historical_operating_ttm=calc,
                    overlap=op['2025-06-30'],flag='TTM_CONFLICT',eligible=False))
            if code=='EVRL' and dim in ('ARQ','MRQ') and period in op and 'gp' in op[period]:
                match=all(int(values[f])==op[period][f] for f in ('revenue','cor','gp'))
                if not match:
                    check(dim=='ARQ' and x['predecessor_same_period'] and all(values[k]=='0' for k in ('revenue','cor','gp')),'前身对照')
                gross.append(dict(key=x['key'],matches=('H1' if period.endswith('06-30') else 'FY_OR_INCEPTION_PERIOD') if match else 'PREDECESSOR_ASSET_ZERO_FLOW',
                   status='QUARTER_NOT_INDEPENDENTLY_CONFIRMED'))
    checked={y['new_index']:y for y in read(PRIOR)['comparison']}
    check(len(lines)==206 and sum(x['paired_index'] is not None for x in lines)==174
       and all(checked[x['raw_index']]['old_index']==x['paired_index'] for x in lines if x['key'][0] in names),'配对')
    check(len(control)==1 and len(mixed)==len(roll)==2 and len(gross)==9 and sum(g['matches']=='PREDECESSOR_ASSET_ZERO_FLOW' for g in gross)==4,'边界')
    report=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
        sources={str(p):sha(p) for p in [PRIOR,REVIEW,STREAM/'fundamentals.json']},tables=tables,operating_statements=statement,
        prospectus=PROSPECTUS,lines=lines,mixed=mixed,roll_control=control,roll=roll,quarter_review=gross,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,report),len(lines),mixed,roll[0])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

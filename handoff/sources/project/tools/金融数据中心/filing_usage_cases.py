"""Identify reported units, prior-year column substitutions and incompatible scopes from the printed statements."""
import hashlib
from collections import Counter
from decimal import Decimal
from pathlib import Path
from center import M,V,check,guard,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from symbol_documents import parse
from kreisler_cells import Tables
from filing_usage_periods import SCOPE,LEDGER
from filing_usage_documents import OUT as FILES,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'使用日前后报原表复核'/sha(SCRIPT)[:16]
PROOF=OUT/'列示及影响.json'
REPORT=FILES/'引用复验-267-d23b88771cc6e24f.json'
POLICY=dict(BASE,目标='从原表列示与跨年比较区分结构化金额错位、单位遗漏和口径变化，核实供应商金额是否同样有误。',范围='选取两个同期间修订未变而后报有差异的主体、两个量级差异主体及一个跨财年零值对照。保留其余未复核项。',判断规则='按明确表头、单位、时间列和相同字段对照。只对证据明确的 SEC 申报号和特定语境建立候选更正，报告口径改变或转期零值不更正。',修复边界='原始申报与供应商数值分开，禁止按金额相似性或倍数直接推断。未独立验收不使用，实算保持暂停。',完成条件='同时核对原报和后报，定位所有受影响的旧使用位置。没有错误的供应商记录不写入更正。')
KLXI=['0001558370-16-004366','0001558370-17-002673']
RAVE=['0001010549-14-000224','0001010549-14-000375','0001010549-15-000172']
LASE=['0001654954-21-009069','0001654954-22-008386','0001654954-22-011331']
MRDN=['0001477932-21-003910','0001477932-21-006196','0001477932-22-004096']
CYRX=['0001144204-16-110227','0001144204-17-014258','0001144204-17-024582','0001144204-18-013595']
def grid(k,cfg,report):
    p=FILES/(k+'.json');check(sha(p)==report['files'][k],'核验回执')
    d=read(p)['raw'];ref=d['receipt'];h,txt=parse(cfg['tasks'][k],ref);seq=h['primary'][0];entry=h['docs'][seq]
    check(all(v for n,v in h['checks'].items() if n!='documents'),'身份')
    raw=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[entry['position']].partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
    check(hashlib.sha256(raw).hexdigest()==entry['body_sha256'],'原表摘要')
    cell=Tables();cell.feed(raw.decode('utf8','replace'));cell.close()
    return [[r for r in table if r] for table in cell.tables],txt[seq],dict(source=sha(p),receipt=ref,seq=seq,body=entry['body_sha256'],eligible=False)
def amounts(row):
    return [Decimal(v.replace(',','')) for v in row[1:] if v!='$']
def proof(k,cfg,report):
    tables,s,d=grid(k,cfg,report)
    def part(i,n,*phrases):
        row=tables[i][:n];check(len(row)==n,'表格行')
        d.update(table=i,rows=row,excerpts=[[s.index(w),w] for w in phrases]);return row
    if k in KLXI:
        r=part(179,5,'(In millions, except share and per share data) 1. DESCRIPTION','Year Ended January 31, 2016 First Second Third Fourth Quarter')
        check(r[0]==['Year Ended January 31, 2016'] and r[1][-1]=='Fourth' and r[3][0]=='Revenues' and r[4][0]=='Cost of sales' and
            sum(amounts(r[3]))==Decimal('1567.4') and sum(amounts(r[4]))==Decimal('1202.4'),'财年季度')
        d['amounts']={item:int(amounts(r[j])[3]*1000000) for j,item in [(3,'revenue'),(4,'cor')]}
    elif k in RAVE:
        if k==RAVE[1]:
            w='for the sole purpose of updating Exhibit 101';d.update(excerpts=[[s.index(w),w]],amounts={})
        else:
            r=part(3,8,'CONDENSED CONSOLIDATED STATEMENTS OF OPERATIONS (In thousands','Three Months Ended Nine Months Ended')
            col=0 if k==RAVE[0] else 1
            check(r[4][0]=='Three Months Ended' and r[5][col]=='March 30,' and r[6][col]=='2014' and r[7][0]=='REVENUES:','季度列')
            d['amounts']={'revenue':int(amounts(r[7])[col]*1000)}
    elif k in LASE:
        if k!=LASE[-1]:
            r=part(20,5,'June 30, 2021 June 30, 2021 June 30, 2020 June 30, 2020 Net revenue')
            check(r[0][0]==r[0][2]=='For the threemonths ended' and r[1][0]=='June 30,|2021' and r[1][2]=='June 30,|2020' and
                r[2][0]=='Net revenue' and r[3][0]=='Cost of goods sold' and r[4][0]=='Gross margin','年度与季度')
            r2=tables[47]
            check(r2[1]==['2021','2020'] and all(amounts(r[i])[:3:2]==amounts(r2[i]) for i in [2,3]),'独立季度列')
            d['other_table']=r2[:4];d['prior_year']=dict(revenue=int(amounts(r[2])[2]),cor=int(amounts(r[3])[2]))
            i=2;col=0
        else:
            r=part(14,6,'Three Months Ending Six Months Ending June 30, June 30, 2022 2021 2022 2021')
            check(r[0][0]=='Three Months Ending' and r[2][1]=='2021' and r[3][0]=='Net Sales' and r[4][0]=='Cost of Goods Sold','后报比较列')
            i=3;col=1
        x,y,z=(amounts(r[i+j])[col] for j in range(3))
        check(x-y==z,'毛利反算')
        d['amounts']=dict(revenue=int(x),cor=int(y))
    elif k in MRDN:
        if k==MRDN[-1]:
            r=part(18,6,'Three Months Ended Six Months Ended April 30, April 30, 2022 2021 2022 2021')
            check(r[2][1]=='2021' and r[5][0]=='Total revenues','合计')
            i=3;col=1
        else:
            r=part(13 if k==MRDN[0] else 14,8,'Three Months Ended April 30, 2021 2020')
            check(r[5][0]=='2021','原报');i=6;col=0
        check(r[i][0]=='Revenues' and r[i+1][0]=='Revenues-related party','关联交易')
        a,b=amounts(r[i])[col],amounts(r[i+1])[col]
        if k==MRDN[-1]:check(a+b==amounts(r[5])[1],'合计复算')
        d['amounts']=dict(line=int(a),related=int(b),total=int(a+b))
    elif k in CYRX[:2]:
        i,j=(227,3) if k==CYRX[0] else (226,9)
        r=part(i,j+1,'A summary of quarterly financial data is as follows ($ in ‘000’s)','Year ended March 31, 2016 Total revenues')
        check(r[1][-1]=='March 31' and r[j-1][0]=='Year ended March 31, 2016' and r[j][0]=='Total revenues','财年切换')
        d['amounts']=dict(revenue=int(amounts(r[j])[3]*1000))
    elif k==CYRX[2]:
        r=part(9,3,'For the Three Months Ended March 31, 2017 2016 Revenues')
        check(r[1][1]=='2016' and r[2][0]=='Revenues','季度')
        d['amounts']=dict(revenue=int(amounts(r[2])[1]))
    else:
        d.update(amounts={},reason='NO_PRINTED_QUARTER_VERIFIED')
    return d
def run():
    guard(OUT,3<<30);cfg=read(SCOPE);report=read(REPORT);ledger=read(LEDGER)
    check(sha(REPORT)=='2d51bbbfb810f06b0047d71e3df485d8971fcf487b6eac0eab140e5850c37119' and sha(SCOPE)==report['source'] and sha(LEDGER)==cfg['ledger'],'绑定')
    cases=KLXI+RAVE+LASE+MRDN+CYRX
    docs={k:proof(k,cfg,report) for k in cases}
    anchors=cfg['anchors'];events=cfg['events'];chosen={cfg['uses'][n]['rid'] for n in (147,183,185,237,744,745,752)}
    fixes=[];affected=[];issues=[];seen=set()
    for i,e in enumerate(events):
        j=e['rid']
        if j not in chosen:continue
        k=e['acc'];a=anchors[j];item=a['item'];d=docs[k];seen.add(k)
        check(report['states'][i]=='MATCH' and e['unit']=='USD' and e['scope']=='EXACT','主键')
        value=Decimal(e['raw_value']);amount=d['amounts'].get(item)
        if k in CYRX+MRDN:
            issues.append(dict(index=i,filing=k,scope='TRANSITION_ZERO_OR_PRECISION' if k in CYRX else 'RELATED_PARTY_BASIS',
                printed=d['amounts'],raw=e['raw_value'],eligible=False))
            continue
        corrected=docs[(KLXI if k in KLXI else RAVE if k in RAVE else LASE)[-1]]['amounts'][item]
        if k!=RAVE[1]:check(amount==corrected,'前后报列示')
        if value==corrected:continue
        reason='PREVIOUS_YEAR_COLUMN' if k in LASE else 'PRINTED_UNIT'
        if reason=='PREVIOUS_YEAR_COLUMN':check(value==d['prior_year'][item],'错列')
        check(k in (KLXI[0],RAVE[0],*LASE[:2]) and amount==corrected,'纠正范围')
        fixes.append(dict(index=i,rid=j,filing=k,cik=e['cik'],ns=e['ns'],tag=e['tag'],pos=e['pos'],unit=e['unit'],start=e['start_day'],
            end=e['end_day'],accepted=e['stamp'],source_value=e['raw_value'],statement_value=corrected,reason=reason,
            provider_arrival=None,origin=d['receipt']['digest'],effective=None,applied=False,eligible=False,rollback='REMOVE_VIEW_ONLY'))
    for n,u in enumerate(cfg['uses']):
        if u['rid'] not in chosen:continue
        x=ledger['details'][n]['read'];affected.append(dict(n=n,key=u['key'],rid=u['rid'],ar=x['ar'],mr=x['mr'],security=x['security_id'],
            dimension=x['dimension'],state=u['state'],eligible=False))
        for z in fixes:
            if z['rid']==u['rid']:check(z['statement_value']==x['ar'],'供应商差异待重核')
    check(len(chosen)==7 and seen==set(cases) and {v['n'] for v in affected}=={147,148,182,183,184,185,234,235,236,237,238,239,744,745,752,753,754,755} and len(fixes)==7,'范围')
    result=dict(program=sha(SCRIPT),policy=POLICY,source=sha(SCOPE),documents=sha(REPORT),ledger=sha(LEDGER),snapshot=V,plan=sha(PLAN),version=RULE,
        docs=docs,candidates=fixes,issues=issues,affected=affected,eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),len(affected),len(issues),Counter(z['reason'] for z in fixes))
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

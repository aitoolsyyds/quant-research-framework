"""Replay changed manager keys from the unmodified ZIPs without SQL arithmetic."""
from collections import Counter,defaultdict
import csv
from decimal import Decimal
from datetime import date
import io
from pathlib import Path
import zipfile

from center import M,check,guard,read,sha,V,external_output_lock
from evidence import save_new,acquisition
from governance import WORK,RULE,PLAN,SNAP
from normalize import connect
from form13_reindex import HEAD,CERT,OUT as EDITS,bound,prior,ROOT,INDEX
from form13_match import verify_master

SCRIPT=Path(__file__)
OUT=WORK/'机构编号原始行复算'/sha(SCRIPT)[:16]
RULES={
'目标':'不复用正式比对的金额、数量或申报归并逻辑，逐行验证补位影响。',
'范围':'编号变化落入原观察窗口的全部管理人季度和该范围的原始双方持仓。',
'业务边界':'验证关联和单位换算的重现性。保密、合报、修订、类别和历史归属仍保留限制。',
'输入':'冻结供应商持仓 ZIP、SEC 各期申报包、全部申报头、管理人候选、编号校对层。',
'输出':'每期原件摘要、双方逐键回读计数、单位换算及不同诊断对账。',
'判断规则':'用 Python 整数和十进制转换从两侧原件逐行累加，与新诊断的完整键、数值、管理人和差额分别对账。',
'核验依据':'申报号、SEC 原件 CUSIP 和类别及送件日、供应商原始行、原始分区总量。',
'容差':'键、数量、金额、差额与行数零偏差。半个显示单位只核查诊断，不放行。',
'异常分类':'键重复、归属不同、缺行、单位偏差、分组冲突、诊断差异。',
'修复方法':'按原始位置和申报号回查，修复代码后生成新版本重新验证。',
'修复边界':'不推测修订效果，不调整原件，不把显示相符当成已证明。',
'关联影响':'Q16、Q19、Q21、Q22 及管理人和证券汇总。',
'独立验收':'与 SQL 计算层互不共用解析与金额换算函数，双向排空原始键集，汇总行数核对。',
'失败恢复':'SEC 逐期验证后保留。D010 原件独立流读，运行前重核哈希。',
'完成条件':'原件全部受影响的行可追溯且键及金额一致，核查只支持局部证据。',
'持续维护':'源版本和规则变更时保留旧证据，另存新版。'}

def raw_vendor(keys,proof):
    path=Path(read(SNAP)['holdings']['path'])
    check(sha(path)==proof['sha256'],'D010 ZIP')
    result={}
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as f:
        check(f.readline().strip()==b'ticker,investorid,securitytype,date,value,units','D010 header')
        selected={(m.encode(),day.encode()) for m,day in keys}
        for n,line in enumerate(f,1):
            if b'"' in line:
                row,=csv.reader([line.decode()],strict=True)
                t,m,s,ds,a,b=row
                if (m,ds) not in keys:
                    continue
            else:
                row=line.rstrip(b'\r\n').split(b',')
                check(len(row)==6,'width')
                if (row[1],row[3]) not in selected:
                    continue
                t,m,s,ds,a,b=[v.decode() for v in row]
            k=(ds,m,t,s)
            check(k not in result,'duplicate vendor')
            result[k]=(Decimal(a)*1000000,Decimal(b)*1000)
    check(n==proof['rows'],'vendor line count')
    return result

def sec_rows(k,scope):
    ref=read(INDEX/k/'原表回读.json')
    archive=ROOT/(k+'.zip')
    check(sha(archive)==ref['archive'] and sha(archive.with_suffix('.zip.json'))==ref['acquisition'],'SEC ZIP')
    member=read(archive.with_suffix('.zip.json'))['tables']['INFOTABLE']['member']
    groups=defaultdict(Counter)
    targets={s.encode() for s in scope}
    with zipfile.ZipFile(archive) as z,z.open(member) as f:
        columns=f.readline().decode('utf-8-sig').strip().split('\t')
        check(columns[0]=='ACCESSION_NUMBER','accession first')
        for n,line in enumerate(f,1):
            if line.split(b'\t',1)[0].strip(b'"') not in targets:
                continue
            row,=csv.reader([line.decode('utf-8')],delimiter='\t',strict=True)
            check(len(row)==len(columns),'SEC width')
            r=dict(zip(columns,row))
            acc=r['ACCESSION_NUMBER']
            units=r['SSHPRNAMTTYPE']
            option=r['PUTCALL']
            family='REVIEW'
            if units=='SH' and option in ('Call','Put'):
                family=option.upper()
            elif not option and units in ('SH','PRN'):
                family=units
            person,day=scope[acc]
            multiplier=1000 if day<date(2023,1,3) else 1
            g=groups[acc,person,r['CUSIP'],family]
            g['rows']+=1
            g['value']+=int(r['VALUE'])*multiplier
            g['units']+=int(r['SSHPRNAMT'])
        check(n==ref['tables']['INFOTABLE']['rows'],'SEC raw rows')
    return groups

def process(db,day,key,scope):
    groups=sec_rows(key,scope)
    path=EDITS/day/'逐键.parquet'
    tally=Counter()
    db.read_parquet(str(path),hive_partitioning=False).create_view('diag',replace=True)
    for row in db.execute("""select accession_number,investorid,cusip,family,source_lines,sec_cash,sec_units,
        vendor_cash,vendor_units,cash_delta,unit_delta,diagnostic,securitytype from diag where accession_number is not null""").fetchall():
        acc,m,cusip,family,n,cash,units,a,b,u,v,status,kind=row
        g=groups.pop((acc,m,cusip,family))
        check((n,cash,units)==(g['rows'],g['value'],g['units']),'SEC source sum')
        tally['sec_rows']+=n
        if kind is None:
            continue
        check((cash-a,units-b)==(u,v),'arithmetic')
        tally['new_pairs']+=1
        if status in ('ON_EDGE','WITHIN_DISPLAY','BOTH_OUTSIDE','UNITS_OUTSIDE','VALUE_OUTSIDE'):
            tests=[abs(u)>50000,abs(v)>50]
            expected=['ON_EDGE' if abs(u)==50000 or abs(v)==50 else 'WITHIN_DISPLAY',
                'VALUE_OUTSIDE','UNITS_OUTSIDE','BOTH_OUTSIDE'][int(tests[0])+2*int(tests[1])]
            check(expected==status,'precision boundary')
            tally['new_display']+=int(not any(tests))
    check(not groups,'SEC-only keys')
    return dict(tally)

def run():
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    scope=sha(prior().parent/'范围.json')
    binding=bound(scope)
    proof=acquisition()['tables']['holdings']
    edits=read(CERT)
    with connect() as db:
        master=verify_master(db)
        rule=save_new(OUT/'规则.json',dict(source=binding,program=sha(SCRIPT),rules=RULES,
            vendor=proof['sha256'],plan=sha(PLAN),master=master,version=RULE,snapshot=V))
        db.read_parquet(str(HEAD/'全部.parquet'),hive_partitioning=False).create_view('h')
        pool=db.execute("""select h.package,h.report_day::varchar,h.original_cik,h.accession_number,h.filed,
             m.investorid from h join managers m on cast(h.original_cik as bigint)=cast(m.cik as bigint)""").fetchall()
        schedule=read(prior().parent/'范围.json')['days']
        targets={(m,d) for k,d,c,a,f,m in pool if len(c)<10 and schedule.get(d,{}).get('package')==k}
        check({d for m,d in targets}==set(edits['edits']) and len(targets)==edits['totals']['managers'],'scope mismatch')
        expected=defaultdict(dict)
        for k,d,c,a,f,m in pool:
            if (m,d) in targets and schedule[d]['package']==k:
                expected[d][a]=(m,f)
        refs={}
        counts=Counter()
        for day,h in edits['edits'].items():
            key=schedule[day]['package']
            ref=OUT/(day+'.json')
            if not ref.exists():
                guard(OUT,4<<30)
                result=process(db,day,key,expected[day])
                save_new(ref,dict(policy=rule,input=h,counts=result))
            r=read(ref)
            check(r['policy']==rule and r['input']==h,'partial audit')
            refs[day]=sha(ref)
            counts.update(r['counts'])
            print(day,dict(counts),flush=True)
        full=raw_vendor(targets,proof)
        counts['rows']=len(full)
        for day in edits['edits']:
            db.read_parquet(str(EDITS/day/'逐键.parquet'),hive_partitioning=False).create_view('diag',replace=True)
            for m,t,s,a,b in db.execute("""select investorid,ticker,securitytype,vendor_cash,vendor_units
                 from diag where securitytype is not null""").fetchall():
                check(full.pop((day,m,t,s))==(a,b),'D010 value')
        check(not full and all(counts[k]==edits['totals'][k] for k in ('new_display','new_pairs','rows','sec_rows')),'D010 and SEC coverage')
        check(bound(scope)==binding and read(OUT/'规则.json')['program']==sha(SCRIPT),'input changed')
        print(save_new(OUT/'原件核算.json',dict(policy=rule,periods=refs,counts=dict(counts),eligible=False)),dict(counts))
if __name__=='__main__':
    with external_output_lock(M/'机构编号原始行复算.lock'):
        run()

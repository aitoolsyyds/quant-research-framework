"""Check each quarter comparison with a fresh XML reader and independent as-of selection."""
import hashlib
from pathlib import Path
from decimal import Decimal
from datetime import datetime
from collections import defaultdict,Counter
from center import M,V,guard,check,sha,read,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_comparative_cases import REPORT_OUT,SOURCE,PROOFS,SCOPE,REPORT,parse,POLICY as BASE
from filing_comparative_timing import BASIS,assemble
from filing_amendment_coverage import facts
SCRIPT=Path(__file__)
OUT=WORK/'季度比较独立回查'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,目标='按每个时点独立查询当时已接收且符合范围的最新事实，核实季度差值与原文位置。',判断规则='按当时可见的全部记录倒查每一项。并列或未核实不得沿用旧值。按不同解析器核实金额、位置、单位精度和缺失。',完成条件='逐时点、逐原件引用、全部正文引文回读一致，六处差异有明确状态，反例通过。仍不证明供应商的历史可用性或差异归因。')
def independent(obs,stamp,v):
    moment=datetime.fromisoformat
    active=[a for a in obs if not a['excluded'] and moment(a['time'])<=moment(stamp)]
    inputs={};numbers={}
    for kind in {a['kind'] for a in active}:
        values=[x for x in active if x['kind']==kind]
        cutoff=max(moment(x['time']) for x in values)
        choices=[x for x in values if moment(x['time'])==cutoff]
        one=choices[0] if len(choices)==1 and choices[0]['verified'] else None
        inputs[kind]=one['acc'] if one else None
        if one:numbers[kind]=Decimal(one['amount'])
    q=numbers.get('Q4')
    diff=numbers['YEAR']-numbers['NINE'] if {'YEAR','NINE'}<=numbers.keys() else None
    return dict(stamp=stamp,inputs=inputs,quarter=None if q is None else str(q),delta=None if diff is None else str(diff),
        same_document=diff is not None and inputs['YEAR']==inputs['NINE'],equals_ar=diff==v['ar'],
        equals_mr=diff==v['mr'],equals_direct=diff is not None and q==diff)
def tests():
    v=dict(ar=2,mr=5)
    def row(i,kind,x,name,ok=True,skip=False):
        return dict(time=f'2015-01-0{i}T02:00:00Z',kind=kind,amount=str(x),acc=name,verified=ok,excluded=skip)
    seq=[row(1,'YEAR',12,'a'),row(2,'NINE',10,'b'),row(3,'Q4',2,'c'),row(4,'YEAR',15,'d',True,True),
         row(5,'YEAR',15,'e'),row(6,'YEAR',16,'f',False),row(7,'YEAR',17,'g'),row(7,'YEAR',17,'h'),
         row(8,'YEAR',10,'i'),row(8,'NINE',10,'i')]
    out=assemble(list(reversed(seq)),v)
    check([p['delta'] for p in out]==[None,'2','2','2','5',None,None,'0'] and out[-1]['same_document']
         and all(independent(seq,p['stamp'],v)==p for p in out),'同刻、排除、未来、无证、零值')
    return len(out)
def run():
    guard(OUT,3<<30);report=read(REPORT_OUT);d=read(SOURCE);raw=read(BASIS);cfg=read(SCOPE);refs=read(REPORT)['files']
    check(sha(REPORT_OUT)=='87188e1914fc97ca56ac4cc994654d85f2b1fc7386a289e3d7ccff4a827890ac'
        and report['source']==sha(SOURCE) and d['input']==sha(REPORT) and d['source']==sha(BASIS) and cfg['plan']==sha(PLAN)
        and d['rows'].keys()==raw['rows'].keys() and d['documents'].keys()==refs.keys()==cfg['tasks'].keys(),'冻结范围')
    requests=defaultdict(list);times=Counter();seen=set();bad=set();index=[];keys=set()
    for rid,r in raw['rows'].items():
        v=r['request'];keys.add((v['cik'],v['item'],v['begin_day'],v['reportperiod']))
        group=d['rows'][rid];obs=group['rows'];check(len(obs)==len(r['series']) and group['request']==v,'输入')
        for a,b in zip(r['series'],obs):
            k=a['acc'];t=cfg['tasks'][k]
            check(a.items()<=b.items() and b['verified'] and b['reference'] not in seen and t['cik']==v['cik']
                and t['acceptanceDateTime']==b['time'] and b['rid']==rid,'引用')
            seen.add(b['reference'])
            requests[k].append(dict(v,rid=b['reference'],begin_day=a['begin'],reportperiod=a['end'],amount=a['amount']))
        stamps=sorted({a['time'] for a in r['series']},key=datetime.fromisoformat)
        seq=[independent(obs,time,v) for time in stamps];last=seq[-1]
        check(seq==group['series'] and group['initial']==seq[stamps.index(v['raw_time'])] and group['final']==last
             and last['equals_mr'] and not group['eligible'],'时点')
        if not last['equals_direct']:
            bad.add(rid);case=report['cases'][rid]
            check(case['inputs']==last and case['state']=='E' and not case['eligible'],'冲突')
        check(group['status']==('BOTH' if last['equals_direct'] else 'ARITHMETIC_ONLY'),'分类')
        times[group['status']]+=len(seq)
    check(bad==set(report['cases']) and len(bad)==6 and len(keys)==10 and seen==set(range(144)) and requests.keys()==refs.keys(),'完整性')
    for k,entries in requests.items():
        p=PROOFS/(k+'.json');doc=read(p);ref=refs[k];f=Path(ref['path']);t=cfg['tasks'][k]
        check(sha(p)==d['documents'][k] and sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'文件')
        evidence=facts(t,ref,entries)
        check(evidence['checks']['timestamp'] and evidence['instance']==doc['instance'] and evidence['checks']==doc['header']['checks'],'申报')
        originals={x['rid']:x for x in doc['results']}
        check(set(originals)=={x['rid'] for x in entries} and len(entries)==len(originals)==len(doc['results']),'明细')
        for r in entries:
            rid=r['rid'];entry=evidence['values'][str(rid)];row=originals[rid]
            check(Decimal(entry['amount'])==Decimal(r['amount']) and [(h[0],h[1],h[2]) for h in entry['hits']]==[(h[0],h[2],h[-1]) for h in row['hits']]
                and [(h[0],h[3]) for h in entry['hits']]==[(h['pos'],h['decimals']) for h in row['precision']],'数值或精度')
            index.append([rid,k,entry['hits']])
        if k in report['locations']:
            m=report['locations'][k];h,texts=parse(t,ref);i,=h['primary'];b=texts[i]
            check(i==m['sequence'] and h['docs'][i]==m['primary'] and hashlib.sha256(b.encode()).hexdigest()==m['normalized']
                and all(b[pos:pos+len(part)]==part for pos,part in m['lookup']),'正文')
    check(report['locations'].keys()<=refs.keys() and len(report['locations'])==8 and not d['eligible'] and not report['applied'],'引用')
    result=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,source=sha(SOURCE),cases=sha(REPORT_OUT),
         tests=tests(),positions=sorted(index),periods=len(keys),instants=dict(times),quotes=sum(len(m['lookup']) for m in report['locations'].values()),
         conflicts=sorted(bad),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),times,result['quotes']);check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()

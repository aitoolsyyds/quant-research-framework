"""Freeze post-quote evidence by event, exact symbol, session and reporting facility. No inferred proceeds."""
from collections import Counter,defaultdict
from pathlib import Path
import csv,gzip
from center import M,V,check,guard,external_output_lock,sha,read
from evidence import save_new
from governance import PLAN,WORK,RULE
from normalize import connect
from settlement_timing import RESULT as TIMES,REPORT,REVIEW,VERSION,POLICY as BASE
from event_history import tape
from event_tape import ROOT,URL
from security_timeline import FILES
from session_replay import CAL
from key_clock_prices import unpack
from symbol_sources import archives
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
INDEX=OUT/'场外报送范围.json'
RESULT=OUT/'报价后报送.json'
ADD='20231109 20231116 20231117 20231120 20240829 20231030 20230801 20241029 20240429 20240301 20240102 20250203 20240702 20250304 20230630 20230502'.split()
POLICY=dict(BASE,目标='定位最后报价后的监管报送。区分转场、变码、合同生效和仍缺少的证据。',
 范围='全部2020项及2033个原窗口。两类报送逐日查存档。FORF增取ACER四日和2021至2025年按新增覆盖转场事件数优先、同分取较晚的12日，原样冻结。未取件列缺口。',
 输入='公司行动原行、代码有效区间、旧窗口和监管公开日文件。末日及退出日保留为边界对照。',
 判断规则='按原代码精确匹配，列主档、末日区间和所有变码双方，不把对手代码当原证券。仅末日之后至退出日之前的报送可作为区间线索。合同当日和其后单列。',
 业务边界='报送仅覆盖部分交易。无记录不能证无交易。代码同名、报送日期及合同条款不证明证券连续、价款、清算或当时可用。不得作为特征、价格、收益或修正值。',
 输出='文件范围、逐日缺口、原行、命中代码和来源、变更时序、合同时间关系及每一窗口的独立计数。',
 独立验收='独立读取原始文本逐行核对全部匹配和未匹配项，重建窗口与覆盖，分别对照转场前后及合并后反例。',
 失败恢复='输入或程序变化另开证据版本。缺件不用其他市场替代。中断后复用冻结清单及已验证原件，默认离线。')
BIND={REPORT:'83f1df1968512356339ec5e08460201952df513de64b14ff90ac583b3170be70',
 REVIEW:'c6af3c6204c7628218b60d3d1351a65a6aaf265e4e4bfdd38a77885e204f881b',
 TIMES:'d66df39c8ad8439dec957858c31dcf1eee2edc839ac1fee520c20d53e5804e95',
 CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
 FILES/'区间.json':'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde',
 M/'现行执行手册.md':VERSION}
def panel():
    check(all(sha(k)==v for k,v in BIND.items()),'上游绑定')
    p=FILES/'periods.parquet'
    check(sha(p)==read(FILES/'区间.json')['files'][p.name],'历史代码')
    act=archives('actions')['snapshot']
    check(sha(Path(act['path']))==act['digest']=='a8f0059843158ede88bacc38823d02f304ebfbc9a378c1be6ef41bb58b1f1a5a','公司行动')
    source={str(k):v for k,v in BIND.items()}
    source.update({str(p):sha(p),act['path']:act['digest']})
    events=read(REPORT)['events']
    refs={a[4]:[e['ticker'],a] for e in events for a in e['actions'] if a[1].startswith(('exchange','tickerchange'))}
    actions={}
    for i,(d,k,t,name,v,ct,cn) in enumerate(unpack(act,'actions'),1):
        if i in refs:
            t0,a=refs[i]
            check([d,k,ct,t]==[a[0],a[1],a[3],t0],'变更原行')
            actions[i]=[d,k,ct,cn,i]
    check(len(actions)==len(refs)==1850,'变更范围')
    hints=defaultdict(list)
    with connect() as db:
        for sid,lo,hi,t,issue in db.execute('select security_id,valid_from,valid_to,symbol_hint,issue from read_parquet(?) order by 1,2',[str(p)]).fetchall():
            hints[sid].append([lo,hi,t,issue])
    days=[r['session_date'] for r in csv.DictReader(gzip.open(CAL,'rt')) if '2015'<=r['session_date'][:4]<='2026']
    check(days==sorted(set(days)),'日历')
    terms={r['id']:r['date'] for r in read(REVIEW)['terms']}
    group={r[0]:r[3] for r in read(REVIEW)['cases']}
    ledger={};request=defaultdict(lambda:defaultdict(list))
    for e in events:
        sid,day=e['id'],e['day']
        check(sid not in ledger and all(w[1]<=day<w[2] and w[2] in days for w in e['windows']),'末日范围')
        switches=sorted(actions[a[4]] for a in e['actions'] if a[4] in actions)
        syms=defaultdict(list)
        syms[e['ticker']].append('MASTER')
        last=[x for x in hints[sid] if x[0]<=day<x[1]]
        for x in last:
            if x[2]:syms[x[2]].append('LAST_INTERVAL')
        for d,k,ct,cn,i in switches:
            if k.startswith('tickerchange') and ct not in ('','N/A'):syms[ct].append(k+'@'+d)
        dates=days[days.index(day):days.index(max(w[2] for w in e['windows']))+1]
        for d in dates:
            for t in syms:request[d][t].append(sid)
        ledger[sid]=dict(ticker=e['ticker'],day=day,group=group[sid],last=last,codes=dict(syms),changes=switches,
                         contract=terms.get(sid),windows=e['windows'],dates=dates)
    check(len(ledger)==2020 and sum(len(r['windows']) for r in ledger.values())==2033,'事件分母')
    return source,ledger,request
def file_for(d,k):
    return ROOT/(k+'shvol'+d.replace('-','')+'.txt')
def freeze(source,ledger,request):
    common=dict(program=sha(SCRIPT),version=RULE,snapshot=V,manual=VERSION,plan=sha(PLAN),policy=POLICY,source=source,events=ledger,extra=ADD)
    if INDEX.exists():
        doc=read(INDEX)
        check(all(doc[k]==v for k,v in common.items()),'输入已变')
        return doc['files']
    files={}
    for d in sorted(request):
        files[d]={}
        for k in ('CNMS','FORF'):
            p=file_for(d,k)
            files[d][k]=sha(p.with_suffix('.json')) if p.exists() else None
    check(all(files[d[:4]+'-'+d[4:6]+'-'+d[6:]]['FORF'] for d in ADD),'新增对照')
    save_new(INDEX,dict(common,files=files))
    return files
def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    source,ledger,request=panel()
    files=freeze(source,ledger,request)
    hits=[];summaries=[];counts=Counter();matches=defaultdict(list)
    for d in sorted(files):
        for k,h in files[d].items():
            counts[k+'_expected']+=len(request[d])
            if h is None:continue
            rec,values=tape(d,k,[0])
            check(rec['meta']==h,'原件已变')
            counts[k+'_tested']+=len(request[d]);counts[k+'_files']+=1;counts[k+'_rows']+=rec['lines']
            for t in sorted(values.keys() & request[d].keys()):
                v=values[t]
                for sid in request[d][t]:
                    contract=ledger[sid]['contract']
                    tag='UNKNOWN' if not contract else 'PRE' if d<contract else 'SAME' if d==contract else 'POST'
                    matches[sid].append(len(hits))
                    hits.append([sid,d,k,t,v['line'],v['raw'],v['positive'],tag])
    for sid,r in ledger.items():
        for w in r['windows']:
            signal,_,end=w[:3]
            inside=[d for d in r['dates'] if r['day']<d<end]
            labs={}
            for k in ('CNMS','FORF'):
                observed=[i for i in matches[sid] if hits[i][2]==k and hits[i][1] in inside and hits[i][6]]
                labs[k]=[sum(bool(files[d][k]) for d in inside),observed]
                counts[k+'_windows']+=int(bool(labs[k][0]))
                counts[k+'_positive']+=int(bool(observed))
            summaries.append([sid,signal,r['day'],end,len(inside),labs,None])
    data=dict(program=sha(SCRIPT),version=RULE,snapshot=V,scope=sha(INDEX),counts=dict(counts),hits=hits,windows=summaries,
              columns=['id','signal','last','exit','inner_sessions','by_kind[days,positive_indices]','payment'],
              hit_columns=['id','day','facility','code','line','raw','positive','contract_date_relation'],eligible=False,applied=0)
    print(RESULT,save_new(RESULT,data),len(hits),counts)
if __name__=='__main__':
    with external_output_lock(M/'报价后交易报送.lock'):run()

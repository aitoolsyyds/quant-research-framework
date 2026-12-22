"""Identify post-quote symbol reuse before considering any external price. Never splice quotations."""
from collections import defaultdict,Counter
from decimal import Decimal
import csv
from datetime import date
from pathlib import Path
from settlement_reports_check import INDEX,RESULT,PROOF,TIMES
from settlement_reports import POLICY as BASE
from governance import WORK,RULE
from security_timeline import FILES
from kibot_reference import inventory,LEDGER,BRANCH
from normalize import connect
from center import M,V,sha,read,external_output_lock,guard,check
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
AUDIT=OUT/'历史代码再用与跨来源.json'
POLICY=dict(BASE,目标='批量排查最后报价后同名代码已关联另一永久号的情况，防止其他证券报价进入旧证券。',
 范围='全部事件原窗口的所有候选代码，覆盖含边界的26940个事件代码日期键，另列窗口内部和退出日。',
 输入='历史身份有效期、监管报送命中、本地Kibot原始逐日文件与日期行号、旧试点待核键。',
 判断规则='候选代码区间采用左闭右开。发现其他证券号时标记身份冲突，缺少其他证券号不能推定延续。正量及价格基本检查仅供交叉定位。期末日整日量不可作为开盘时刻证据。',
 输出='每键的候选证券号、外部行情行位置及状态，每窗口的代码冲突、未映射、报送与独立行情出现情况。只写行索引，不复制历史行情。',
 独立验收='Python遍历区间与DuckDB有效期连接逐键比较。原始CSV与数据库文本解析独立核对日期、字段和计数。验证AZPN、BATRA等代码重用反例和ACER缺映射对照。')
def run():
    guard(OUT,4<<30)
    audit=read(PROOF);a=read(INDEX);b=read(RESULT);events=a['events']
    periods=FILES/'periods.parquet'
    check(sha(PROOF)=='c055f42becb0717ec36d533f09982f552b7bb35563dbe47115961e43381f45f2'
          and sha(INDEX)==audit['scope'] and sha(RESULT)==audit['input'] and sha(periods)==a['source'][str(periods)]
          and sha(TIMES)==a['source'][str(TIMES)] and sha(LEDGER)=='06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a','证据版本')
    sources={str(p):sha(p) for p in [INDEX,RESULT,PROOF,periods,TIMES,LEDGER]}
    keys=[(sid,t,d) for sid,r in events.items() for t in r['codes'] for d in r['dates']]
    check(len(keys)==len(set(keys))==26940,'原键')
    wanted={(t,d) for sid,t,d in keys}
    raw=inventory()['raw']
    syms=sorted({t for _,t,d in keys}&set(raw))
    intervals=defaultdict(list);prices={};nrows=0
    with connect() as db:
        db.read_parquet(str(periods)).create_view('timeline')
        for t,sid,lo,hi in db.sql('select symbol_hint,security_id,valid_from,valid_to from timeline').fetchall():
            intervals[t].append((lo,hi,sid))
        db.execute('create temp table queries as select unnest(?) sid,unnest(?) t,unnest(?) d',list(map(list,zip(*keys))))
        links=defaultdict(list)
        for sid,t,d,other in db.sql("""select q.sid,q.t,q.d,r.security_id from queries q join timeline r
            on r.symbol_hint=q.t and q.d>=r.valid_from and q.d<r.valid_to order by 4""").fetchall():
            links[sid,t,d].append(other)
        for t in syms:
            p=BRANCH/'raw/kibot/raw'/(t+'.csv')
            check(sha(p)==raw[t]['sha256'],'独立行情原件')
            sources[str(p)]=raw[t]['sha256']
            with p.open(newline='') as f:rows=list(csv.reader(f,strict=True))
            q=db.execute("""select * from read_csv(?,header=false,all_varchar=true,delim=',',parallel=false,
                columns={'day':'varchar','o':'varchar','h':'varchar','l':'varchar','c':'varchar','v':'varchar'})""",[str(p)]).fetchall()
            check(len(rows)==len(q)==raw[t]['rows'] and all(tuple(row)==x for row,x in zip(rows,q)),'独立文本解析')
            nrows+=len(q)
            for n,row in enumerate(rows,1):
                mo,da,yr=map(int,row[0].split('/'));d=date(yr,mo,da).isoformat()
                if (t,d) not in wanted:continue
                check((t,d) not in prices,'重复代码日')
                o,h,l,c,v=map(Decimal,row[1:])
                prices[t,d]=[n,'QUOTE' if 0<l<=min(o,c)<=max(o,c)<=h and v>0 else 'CHECK']
    bykey=defaultdict(list);index={};data=[]
    for i,(sid,d,k,t,n,row,pos,tag) in enumerate(b['hits']):
        if pos:bykey[sid,t,d].append(i)
    for sid,t,d in keys:
        ids=sorted(s for lo,hi,s in intervals[t] if lo<=d<hi)
        check(ids==links[sid,t,d],'历史区间重建')
        state='OTHER_ID' if any(s!=sid for s in ids) else 'NO_ID' if not ids else 'WITHIN_INTERVAL'
        price=prices.get((t,d),[None,'NO_ROW' if t in syms else 'NO_FILE'])
        index[sid,t,d]=len(data)
        data.append([sid,t,d,ids,state,price,bykey[sid,t,d]])
    orig={(r[0],r[1]):r[6] for r in read(TIMES)['observations']}
    tally=Counter();groups=defaultdict(Counter);summaries=[];examples=[]
    for sid,sig,start,end,n,labs,paid in b['windows']:
        vals=events[sid];trial=orig[sid,sig]
        ids=[index[sid,t,d] for t in vals['codes'] for d in vals['dates'] if start<d<end]
        exit_ids=[index[sid,t,end] for t in vals['codes']]
        inner=[data[i] for i in ids]
        hit=sorted(j for z in inner for j in z[6])
        check(hit==sorted(labs['CNMS'][1]+labs['FORF'][1]) and len(inner)==n*len(vals['codes']),'窗口证据')
        conflict=[i for i in ids if data[i][4]=='OTHER_ID' and data[i][6]]
        price=[i for i in ids if data[i][5][1]=='QUOTE']
        collision=[i for i in price if data[i][4]=='OTHER_ID']
        joint=[i for i in price if data[i][6]]
        at_exit=[i for i in exit_ids if data[i][5][1]=='QUOTE']
        flags=dict(reports=hit,report_other_id=conflict,price=price,price_other_id=collision,price_and_report=joint,
                   joint_other_id=[i for i in joint if i in collision],end_day_price=at_exit,
                   end_day_other_id=[i for i in at_exit if data[i][4]=='OTHER_ID'])
        for group in ['ALL']+(['PRIOR'] if trial else []):
            groups[group]['windows']+=1
            for key,li in flags.items():groups[group][key]+=int(bool(li))
        for i in conflict:
            for j in data[i][6]:tally[b['hits'][j][2]]+=1
        if conflict or joint or (trial and (hit or price)):
            examples.append([sid,vals['ticker'],sig,sorted({v for i in conflict+joint for v in data[i][3]}),trial])
        summaries.append([sid,sig,flags,exit_ids,None])
    check(len(summaries)==2033 and groups['ALL']['reports']==229 and groups['PRIOR']['windows']==96,'逐窗口范围')
    for key,other in [(('SHARADAR:197356','AZPN','2022-05-17'),'SHARADAR:638677'),
                      (('SHARADAR:119233','BATRA','2023-07-19'),'SHARADAR:640242')]:
        item=data[index[key]]
        check(other in item[3] and item[4]=='OTHER_ID' and item[6],'同名异号')
    x=data[index['SHARADAR:196508','ACER','2023-11-20']]
    check(x[4]=='NO_ID' and x[6],'无映射')
    doc=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,source=sources,rows=nrows,symbols=syms,groups=dict(groups),
             report_conflicts=dict(tally),examples=examples,fields=['id','code','day','id_hints','state','raw_line_state','positive_report_indices'],
             lookup=data,windows=summaries,window_fields=['id','signal','flags_reports_index_hits_others_index_lookup','exit_keys','payment'],applied=0,eligible=False)
    OUT.mkdir(parents=True,exist_ok=True)
    print(AUDIT,save_new(AUDIT,doc),len(syms),nrows,len(prices),dict(groups),dict(tally),examples[:3])
if __name__=='__main__':
    with external_output_lock(M/'报价后交易报送.lock'):run()

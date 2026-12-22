"""Independent Python replay of fiscal dates and branch dependencies on the two input vintages."""
import csv,gzip
from bisect import bisect_right
from collections import Counter,defaultdict
from datetime import datetime,timedelta
from pathlib import Path
from center import M,V,sha,read,guard,check,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_clock import REPORT,DIR,VERSION,CAL,inputs,POLICY as BASE
from incremental_fiscal import bindings,expand
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
PROOF=OUT/'两版逐键日期核对.json'
POLICY=dict(BASE,目标='不运行指标，按旧分支逐项复原日期、原始序号和时点限制。观察较早候选是否会受本版数据变动影响。',
 范围='346942个原试算键、111517个时间扣留键、全部旧直接原报和新版同范围年季候选。正式公布、身份及金额独立审查。',
 判断规则='同一月末并列报告期或财季冲突时保留异常。旧键日期、模型锚点与上次修订分别处理。序号仅在各自版本有效。跨版按原报证券、维度、报告日及报告期比较，不按记录顺序接续。',
 独立验收='以每证券日期顺序重新选出证据位置，比较原报告轴与数据库生成的候选序号。按报告期所属月份、财季序号、年结月验证连续。边界含等时、不含晚一微秒。',
 输出='两版分支结构及变更汇总、受影响键、原因、原依赖与新依赖变化。记录旧有值、缺值及早先候选各自限制，禁止推导新值。')
def month(d):return int(d[:4])*12+int(d[5:7])-1
def roster():
    with gzip.open(CAL,'rt') as f:
        sessions={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    days=sorted(sessions)
    anchor={month(d):sessions[n] for d,n in zip(days,days[1:]) if month(d)!=month(n)}
    def next_time(date):
        ix=bisect_right(days,date)
        return sessions[days[ix]] if ix<len(days) else None
    return sessions,anchor,next_time
def sources(db,table,when):
    history=defaultdict(list);counts=Counter()
    old=table=='old'
    extra=',ordinal,modeled_utc' if old else ',null,null'
    cur=db.execute("""select security_id,dimension,date,reportperiod,fiscalperiod,ticker"""+extra+' from '+table+' order by security_id,dimension,reportperiod,date')
    while batch:=cur.fetchmany(25000):
        for sid,dim,d,r,fp,t,ordinal,model in batch:
            clk=when(d)
            if old:check(clk and clk==datetime.fromisoformat(model),'原模拟时钟')
            history[sid,dim].append((month(r),clk,r,fp,d,ordinal,t))
            counts[dim]+=1
    check(sum(counts.values())==(327788 if old else 327980),'原报分母')
    return history
def choose(history,dim,t,cut,anchors,early):
    visible={}
    for row in history:
        m,clock,r,fp,*_=row
        if m<t-32 or m>t-4 or not clock or clock>cut or (early and anchors[m+4]>cut):continue
        if m in visible and visible[m][2:4]!=(r,fp):return 'AXIS_CONFLICT',[]
        visible[m]=row
    if not visible:return 'NO_EARLIER',[]
    rows=sorted(visible.values())[-4 if dim=='ARQ' else -1:]
    last=rows[-1][0]
    if last<t-18:return 'STALE',rows
    if anchors[last+4]>cut:return 'LATE_ANCHOR',rows
    if dim=='ARQ':
        if len(rows)!=4:return 'SHORT_HISTORY',rows
        seq=[];yearends=set()
        for m,_,r,fp,*_ in rows:
            y=int(fp[:4]);q=int(fp[-1]);seq.append(y*4+q)
            yearends.add((m+3*(4-q))%12)
        if len(yearends)!=1 or seq!=list(range(seq[0],seq[0]+4)):return 'QUARTER_GAPS',rows
    return 'EARLIER_CANDIDATE',rows
def refs(rows):return [r[5] for r in rows]
def keys(rows):return [(r[2],r[3],r[4],r[6]) for r in rows]
def test():
    cut=datetime.fromisoformat('2025-05-30T20:00:01+00:00');later=cut+timedelta(microseconds=1)
    row=(10,cut,'2025-01-31','2025-FY','2025-02-26',1,'T')
    check(choose([row],'ARY',14,cut,{14:cut},True)[1]==[row] and
      choose([row],'ARY',14,cut,{14:later},True)[1]==[] and
      choose([row],'ARY',14,cut,{14:later},False)[0]=='LATE_ANCHOR','等时与越界')
def run():
    guard(OUT,5<<30);test()
    check(sha(REPORT)=='5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9'
       and all(sha(DIR/n)==h for n,h in read(REPORT)['files'].items()),'时间证据')
    paths,old_path,ref=inputs();check(read(REPORT)['source']==ref,'冻结版本')
    meta,prior,src=bindings();check(meta['old']==old_path,'原投影')
    cal,anchors,when=roster()
    summary=Counter();totals=Counter();diff=[];counts=Counter();risks=Counter()
    with connect() as db:
        q=expand(db,meta,prior)
        db.fetchall()
        db.read_parquet(paths,hive_partitioning=False).create_view('trial')
        db.read_parquet(str(DIR/'截止日与备选.parquet')).create_view('results')
        older=sources(db,'old',when);latest=sources(db,'wanted',when)
        lookup={(s,d,dim): (idx or [],state) for s,d,dim,idx,state in q('select security_id,d,route,earlier_ids,earlier_state from results').fetchall()}
        changed={(s,dim,reported,period):k for s,dim,reported,period,k in q('select security_id,dimension,date,reportperiod,kind from delta').fetchall()}
        check(len(lookup)==111517 and len(changed)==671,'分母')
        q("""select security_id,observation_date,route,reason,cutoff_utc,
          if(route='ARY',annual_ordinals,quarter_ordinals),if(route='ARY',annual_anchor,quarter_anchor),numerical_state
          from trial order by 1,2""")
        while batch:=db.fetchmany(20000):
            for s,d,dim,reason,cut,chosen,anchor,state in batch:
                cutoff=datetime.fromisoformat(cut);t=month(d)
                check(cutoff==cal[d]+timedelta(seconds=1),'截止时间')
                before=older.get((s,dim),[]);after=latest.get((s,dim),[])
                why,rows=choose(before,dim,t,cutoff,anchors,False)
                if why in ('NO_EARLIER','STALE','AXIS_CONFLICT'):
                    check(not chosen and not anchor,'空路径')
                else:
                    check(refs(rows)==chosen and anchors[rows[-1][0]+4]==datetime.fromisoformat(anchor),'原申报顺序')
                held=why=='LATE_ANCHOR'
                check(held==(reason=='MODEL_ANCHOR_AFTER_CUTOFF'),'旧版锚点')
                phase='ANCHOR' if held else state
                totals[phase]+=1
                if held:
                    why,rows=choose(before,dim,t,cutoff,anchors,True)
                    check(lookup.pop((s,d,dim))==(refs(rows),why),'独立较早候选')
                    counts[why]+=1
                now,new=choose(after,dim,t,cutoff,anchors,held)
                deltas=sorted({changed[s,dim,r[4],r[2]] for r in rows+new if (s,dim,r[4],r[2]) in changed})
                structural=why!=now or keys(rows)!=keys(new)
                if structural or deltas:
                    risks[phase]+=1
                    diff.append([s,d,dim,phase,why,now,refs(rows),[list(k) for k in keys(new)],deltas])
                if held:
                    summary[now]+=1
                    if why=='EARLIER_CANDIDATE' and not (structural or deltas):risks['candidate_keys_unchanged']+=1
    check(not lookup and sum(totals.values())==346942 and totals['ANCHOR']==111517 and
          dict(counts)=={v[0]:v[1] for v in read(REPORT)['stats']['earlier_state']},'全量')
    doc=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,manual=VERSION,plan=sha(PLAN),source=sha(REPORT),
       refs=src,totals=dict(totals),earlier_old=dict(counts),earlier_new=dict(summary),impact=dict(risks),
       columns=['id','observation','dimension','old_state','old_structure','new_structure','old_ordinals','new_report_keys','changes'],
       changed=diff,limits=['沿用旧试算选择的分支，仅查其来源。新旧公司与供应商接收证据未自动补齐。','空候选和旧扣留仍保留。结构一致不证明金额、时点、跨期口径或身份。'],eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(PROOF,save_new(PROOF,doc),totals,counts,summary,risks,len(diff))
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()

"""Independent replay of historical eligibility arrays and the resulting price dependencies."""
import argparse,ast,csv,gzip,struct,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from session_replay import CAL
from normalize import connect
from transfer_trial import OUT as TRIAL,POLICY as BASE
from transfer_evidence import OUT as TRACE
from usage import TASKS,Q
SCRIPT=Path(__file__)
OUT=WORK/'转板试算独立复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从逐日资格原始数值矩阵和逐项试算文件直接复核受影响范围、代码与日期。只验证历史记录。',
    输入='历史日表 11 份矩阵、资格索引、原始日历、交易证据、旧试算及逐批证据。',
    输出='全部资格位置计数、转场领先候选资格明细、所涉四项影响、预热版本差异、旧试算中缺数的原始状态。',
    判断规则='区分观察日与下一交易日判定时间。缺数沿旧试算确认每个依赖端点。递推窗口触及未必构成首个缺口。禁止把当日缺值视为已存在的错误值。',
    独立验收='固定宽度原始数组无对象解码。按日历日期逐步对照状态和原因，独立重建十二个月末与十日前日期。试算覆盖与数据正式资格分别保留。')
def numeric(z,k,fmt,dims,size):
    raw=z.read(k+'.npy')
    check(raw[:8]==b'\x93NUMPY\x01\x00','格式')
    start=10+int.from_bytes(raw[8:10],'little')
    check(start<=4096 and ast.literal_eval(raw[10:start].decode('ascii'))==dict(descr=fmt,fortran_order=False,shape=dims),'数组规范')
    check(len(raw)-start==size,'数组长度')
    return raw[start:]
def states(files,days,events):
    sample=next(v for v in files.values() if v['lane']=='price188')
    file=Path(sample['scope']['path']).parent/'候选键预检.json'
    a=read(file)
    audit=Path(a['audit']);ax=read(audit);source=Path(ax['source'])
    monthly=Path(read(TASKS.parent/'公共输入候选索引.json')['roster']['path'])
    check(sha(audit)==a['audit_sha256'] and sha(source)==ax['source_sha256']=='0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd'
         and sha(monthly)==ax['monthly_sha256'] and sha(CAL)==ax['calendar_sha256'] and ax['strict_known_at_proven'] is False,'资格源')
    expected={d:i for i,d in enumerate(days) if '2015'<=d[:4]<='2025'}
    order={e['observation']:e for e in ax['days']}
    check(list(order)==list(expected),'交易日')
    todo=defaultdict(list)
    for (sid,d),kind in events.items():
        if d in expected:todo[d].append([sid,kind])
    tally=Counter();total=Counter();details=[];pins={}
    for year in range(2015,2026):
        part=read(source)['years'][str(year)]
        for k in ['array','index','commit','root_verification']:
            check(sha(Path(part[k]['path']))==part[k]['sha256'],'旧资格文件')
        pins[str(year)]={k:part[k] for k in ['array','index','commit','root_verification']}
        ref=read(Path(part['index']['path']))
        code=ref['state_codes']
        count=part['observations'];cols=21052
        check(code=={'ELIGIBLE':1,'EXCLUDED':0,'UNKNOWN':2} and not ref['strict_known_at_proven'],'标记')
        with zipfile.ZipFile(part['array']['path']) as z:
            ids=struct.unpack('<'+str(cols)+'q',numeric(z,'native','<i8',(cols,),cols*8))
            loc={'SHARADAR:'+str(t):i for i,t in enumerate(ids)}
            check(len(loc)==cols,'主档重复')
            state=numeric(z,'state','|u1',(count,cols),count*cols)
            reason=numeric(z,'reason','|u1',(count,cols),count*cols)
            clock=numeric(z,'date','<U10',(count,),count*40).decode('utf-32-le')
        for i,row in enumerate(ref['appointments']):
            d=row['observation_session'];decision=clock[10*i:10*i+10]
            check(decision==row['decision_session']==days[expected[d]+1]==order[d]['decision'] and order[d]['row_index']==i
                and row['actual_available_at'] is None and row['strict_known_at_proven'] is False,'时点')
            lookup=ref['reason_codes_by_decision_date'][decision]
            rev={v:k for k,v in lookup.items()}
            check(len(rev)==len(lookup),'原因编码')
            table=bytes([2 if rev.get(n,'').startswith('UNKNOWN_') else 1 if rev.get(n)=='ELIGIBLE_VENDOR_RECONSTRUCTION'
                else 0 if n in rev else 255 for n in range(256)])
            start=i*cols
            segment=state[start:start+cols]
            check(reason[start:start+cols].translate(table)==segment,'资格状态')
            counts={k:segment.count(v) for k,v in code.items()}
            check(sum(counts.values())==cols and all(order[d][k]==v for k,v in counts.items()),'每日计数')
            total.update(counts)
            for sid,kind in todo.pop(d,[]):
                j=loc[sid]
                label=rev[reason[start+j]]
                details.append([sid,d,decision,state[start+j],label,kind,year,i,j])
                tally[label]+=1
    check(not todo and total==ax['totals'],'矩阵范围')
    with connect() as db:
        matches=db.execute("""select last_month_session,eligibility_reason from read_parquet(?)
             where security_id='SHARADAR:108179' and score_month between 202411 and 202512 order by 1""",[str(monthly)]).fetchall()
    check(len(matches)==14 and all(x[1]=='EXCLUDED_HISTORICAL_SIC6798_REIT_PROXY' for x in matches),'MKZR 月资格')
    return dict(rows=sum(total.values()),totals=dict(total),target=dict(tally),audit=sha(audit),source=sha(source),
        matrix=pins,monthly=sha(monthly),monthly_mkzr=[list(r) for r in matches]),details
def check_outputs(folder,files,events,details,days,doc):
    pos={d:i for i,d in enumerate(days)}
    ends=sorted({d[:7]:d for d in days}.values())
    last={d:i for i,d in enumerate(ends)}
    bysid=defaultdict(list)
    for sid,d in events:bysid[sid].append(d)
    eligible={(s,d) for s,d,_,v,*_ in details if v==1}
    checks={}
    with connect() as db:
        for lane,purpose in [('price188','ROC10'),('price77','NATR14'),('month56','MOM12_1'),('fiscal','GP_AT')]:
            series=[]
            for item in files.values():
                if item['lane']!=lane:continue
                p=Path(item['output']['path'])
                check(sha(p)==item['output']['sha256'] and sha(p.with_suffix('.json'))==item['receipt'] and
                     sha(p.parent/'输入.json')==item['output']['binding'] and sha(p.parent/'汇总.json')==item['summary'],'原试算')
                series.append(str(p))
            check(len(series)==132,'月数')
            cols={'price188':'lag_day,lag_close is null,current_close is null,modeled_roc_pct is null',
                  'price77':'seed_date,first_missing_day,modeled_natr_pct is null,formula_version',
                  'month56':'list_transform(closeadj,lambda v: v is null),modeled_return is null','fiscal':'reason'}[lane]
            status='reason' if lane=='fiscal' else 'numerical_status'
            result=db.execute(f"""select security_id,observation_date,{status},release_state,{cols} from read_parquet(?,hive_partitioning=false)
                where security_id in (select unnest(?))""",[series,list(bysid)]).fetchall()
            today=set();details3=[];obs=set();ids=set();total=Counter();types=Counter()
            for sid,day,st,release,*values in result:
                if (sid,day) in events:today.add((sid,day))
                if lane=='fiscal':continue
                candidates=[]
                if lane=='price188':
                    prev=days[pos[day]-10]
                    check(prev==values[0],'历史日期')
                    candidates=[(day,'CURRENT',values[2],values[3]),(prev,'LAG',values[1],values[3])]
                elif lane=='price77':
                    old=day<'2018-01-01'
                    check(values[0]==('2014-01-02' if old else '2018-01-02') and
                        values[3]==('RESEARCH_SEED20140102_DAILY_v1' if old else 'PROJECT_STATE_SEED20180102_DAILY_v1'),'预热日')
                    for d in bysid[sid]:
                        if values[0]<=d<=day:
                            dep='FIRST_GAP' if values[1]==d else 'EARLIER_GAP' if values[1] and values[1]<d else 'POSSIBLE_WINDOW'
                            candidates.append((d,dep,values[1]==d,values[2]))
                else:
                    check(day in last,'月末')
                    for i,d in enumerate(ends[last[day]-12:last[day]]):
                        if (sid,d) in events:candidates.append((d,'ENDPOINT',values[0] is None or values[0][i],values[1]))
                for d,role,blank,held in candidates:
                    kind=events.get((sid,d))
                    if not kind:continue
                    obs.add((sid,day));ids.add(sid)
                    total.update(dict(pairs=1,first_gap_or_missing_endpoint=int(blank),nonblank_outputs=int(not held)))
                    types[role,st]+=1
                    if kind=='NASDAQ_REPORT_AND_BAR':details3.append([sid,d,day,st,role,blank,held])
            check(today=={(z[0],z[1]) for z in read(folder/(lane+'-资格同日.json'))},'同日资格')
            if lane.startswith('price'):check(today==eligible,'逐日资格键')
            if lane=='fiscal':
                checks[purpose]=dict(direct=len(today))
                continue
            baseline=read(folder/(lane+'-三方依赖.json'))
            check(sorted(details3)==sorted([z[:2]+z[5:] for z in baseline]),'三方观察日')
            summary=dict(total,observations=len(obs),ids=len(ids),types=[[r,s,c] for (r,s),c in sorted(types.items())])
            check(summary==doc['stats'][purpose]['dependencies']['all'],'全部影响 '+lane)
            checks[purpose]=dict(direct=len(today),all=summary,observation_keys=sorted([list(r) for r in obs]))
    return checks
def run(b):
    guard(OUT,4<<30)
    area=TRIAL/str(b);prior=TRACE/str(b)
    p=area/'原试算影响.json'
    doc=read(p)
    cfg=read(area/'范围.json')
    check(doc['binding']==sha(area/'范围.json') and cfg['program']==sha(SCRIPT.with_name('transfer_trial.py')) and
        cfg['snapshot']==V and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['source']==sha(prior/'逐日回查.json')
        and all(sha(area/name)==h for name,h in doc['files'].items()) and cfg['calendar']==sha(CAL)
        and cfg['index']==sha(area/'原试算定位.json') and sha(prior/'逐日.json')==read(prior/'逐日回查.json')['files']['逐日.json'],'范围核对')
    with gzip.open(CAL,'rt') as f:days=[z['session_date'] for z in csv.DictReader(f)]
    files=read(area/'原试算定位.json')
    events={(z['security_id'],z['day']):z['state'] for z in read(prior/'逐日.json')}
    matrix,details=states(files,days,events)
    checks=check_outputs(area,files,events,details,days,doc)
    dest=OUT/str(b)
    dest.mkdir(parents=True,exist_ok=True)
    outputs={n:save_new(dest/n,v) for n,v in [('矩阵复核.json',matrix),('资格原因.json',details),('历史依赖.json',checks)]}
    flags=Counter(z[4] for z in details if z[5]=='NASDAQ_REPORT_AND_BAR')
    path=dest/'独立核对.json'
    info=dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,source=sha(p),files=outputs,eligible=False,
               matrix=matrix['rows'],scope=len(details),affected={k:v['direct'] for k,v in checks.items()},review=dict(flags))
    print(path,save_new(path,info),info['matrix'],len(details),flags)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('batches',type=int,choices=(2,4))
    with external_output_lock(M/'转板历史独立复核.lock'):run(p.parse_args().batches)

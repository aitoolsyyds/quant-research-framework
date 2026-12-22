"""Keep observation date and eligibility decision separate across all 528 frozen MVP batches."""
from collections import Counter,defaultdict
from datetime import datetime,timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import csv,gzip,struct
from center import M,check,sha,guard,read,external_output_lock
from governance import WORK
from evidence import save_new
from normalize import connect
from transfer_trial_check import numeric,CAL
from key_impact import OUT as PREVIOUS,REPORT as BASE_REPORT,config as earlier,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'首批观察日与资格日勾稽'/sha(SCRIPT)[:16]/PREVIOUS.parent.name
FINAL=OUT/'日期对照'
REPORT=FINAL/'时点核验.json'
POLICY=dict(BASE,目标='查明同观察日和同判定日两个口径造成的样本差异，独立回查原来的 528 个研究分母。',
 输入='历史 C136 逐日矩阵、交易时钟、四项建模键、月末原资格全表及原始行动的角色映射。',
 判断规则='前一日观测和下一交易日判定分别绑定。月末资格在月末时点匹配。逐交易日对齐原始预约和时区，不补未知，不用周末或日历日偏移。',
 范围='2015 至 2025 年 132 个月与全部日频观察，跨年判定保留到 2026 年第一个交易日。所有证券包括未入选及资格未知。',
 核验依据='建模日历与矩阵、原批次观察和截止列、旧全证券月末资格。旧代码只读，不运行因子。',
 输出='合资格、排除、未知三状态转移表及具体差异原因、观察日和判定日行动重合、不可覆盖边界。',
 业务边界='同一供应商重建范围只验证内部勾稽。同一时点相符也不能证明历史资格、实际可用、交易或收益。不得改变信号时点来凑齐名单。',
 独立验收='逐字节复核每个位置和原因。独立按原交易日历映射观察及资格，再用 SQL 比较两类日频和两类月末原键，覆盖所有入样日期和未知。',
 完成条件='年度矩阵、四套建模键及全部月末位置逐一核完。任何真实时点或资格证据缺失仍保留 D/P。')

def inputs():
    cfg=earlier()
    check(sha(BASE_REPORT)=='b1c252f16bf41bf0be88c3ca21c9f6e93de093dd4bb087716514fc035574b746'
       and read(BASE_REPORT)['binding']==sha(PREVIOUS/'条件.json') and read(PREVIOUS/'条件.json')==cfg
       and all(sha(BASE_REPORT.parent/k)==h for k,h in read(BASE_REPORT)['files'].items()),'前置核验')
    audits=set()
    for group in ('price188','price77'):
        for item in cfg['groups'][group]:
            p=Path(item['path']).parent/'候选键预检.json'
            receipt=read(p)
            check(receipt['sha256']==item['sha256'] and receipt['batch_id']==item['batch'],'日键')
            audits.add((receipt['audit'],receipt['audit_sha256']))
    (p,h),=audits
    audit=read(Path(p))
    index=Path(audit['source'])
    check(h==sha(Path(p)) and sha(index)==audit['source_sha256']=='0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd'
          and audit['calendar_sha256']==sha(CAL)==cfg['meta']['calendar'] and audit['monthly_sha256']==cfg['meta']['roster']
          and not audit['strict_known_at_proven'],'原矩阵')
    refs=read(index)['years']
    pins={}
    for y in range(2015,2026):
        part=refs[str(y)]
        pins[str(y)]={k:part[k] for k in ('index','array','commit','root_verification')}
        check(all(sha(Path(f['path']))==f['sha256'] for f in pins[str(y)].values()),'资格文件')
    return cfg,audit,dict(policy=POLICY,program=sha(SCRIPT),prior=sha(BASE_REPORT),version=cfg['version'],plan=cfg['plan'],
       source=str(index),index=sha(index),matrix=pins,audit=p,audit_sha=h,calendar=sha(CAL),eligible=False)

def load_calendar(audit):
    with gzip.open(CAL,'rt') as f:
        session=[(v['session_date'],datetime.fromisoformat(v['close'])) for v in csv.DictReader(f)]
    days=[d for d,_ in session]
    check(days==sorted(set(days)),'日历')
    decision={d:e for d,e in zip(days,days[1:]) if '2015'<=d[:4]<='2025'}
    checks={a['observation']:a for a in audit['days']}
    check(list(decision)==list(checks) and len(checks)==len(audit['days'])==2766,'交易日范围')
    ends={d[:7]:d for d in decision}
    check(len(ends)==132,'月份数')
    return dict(session),decision,checks,set(ends.values())

def candidates(db,files,yr,monthly,cal,decision,ends):
    paths=[r['path'] for r in files if r['month'].startswith(yr)]
    check(len(paths)==12,'年度分区')
    model='null,false' if monthly else 'qualification_asof_model,strict_known_at_proven'
    data=db.execute("""select observation_date,cutoff_utc,"""+model+""",
               list(split_part(security_id,':',2)::bigint),countif(not starts_with(security_id,'SHARADAR:'))
               from read_parquet(?,hive_partitioning=false) group by 1,2,3,4""",[paths]).fetchall()
    output={}
    for d,c,m,strict,sec,bad in data:
        e=d if monthly else decision[d]
        check(not bad and not strict and d not in output and len(set(sec))==len(sec) and
           datetime.fromisoformat(c)==cal[e]+timedelta(seconds=1) and
           (monthly or datetime.fromisoformat(m)==cal[e]),'截止或重键 '+d)
        output[d]=set(sec)
    check(set(output)=={d for d in (ends if monthly else decision) if d.startswith(yr)},'集合缺日')
    return output

def run_check(db,cfg,audit,refs,folder,changes,changes_stream):
    cal,decision,checks,ends=load_calendar(audit)
    groups=cfg['groups']
    db.read_parquet(cfg['common']['roster']['resolved_path']).create_view('roster')
    db.read_parquet(str(BASE_REPORT.parent/'版本引用.parquet')).create_view('issues')
    q=db.execute
    actions=defaultdict(lambda:defaultdict(set))
    for row,d,a,b in q('select original_row,date,primary_id,peer_id from issues').fetchall():
        for sid in {a,b}-{None}: actions[d][int(sid.split(':')[1])].add(row)
    prior_hits={(i,d,int(s.split(':')[1])) for i,d,s in q('select * from read_parquet(?)',[str(BASE_REPORT.parent/'price188.parquet')]).fetchall()}
    scope=Counter()
    transition=Counter()
    reasons=Counter()
    exposures=Counter()
    daily=set()
    monthly=set()
    matrix_days=set()
    seen=0
    width=21052
    head=None
    for year,files in refs['matrix'].items():
        daily_rows=candidates(db,groups['price188'],year,False,cal,decision,ends)
        check(daily_rows==candidates(db,groups['price77'],year,False,cal,decision,ends),'日频键集合')
        monthly_rows=candidates(db,groups['month56'],year,True,cal,decision,ends)
        check(monthly_rows==candidates(db,groups['fiscal'],year,True,cal,decision,ends),'月末键集合')
        all_months=defaultdict(dict)
        for date,code,ok,unknown,asof in q("""select last_month_session,permaticker,eligible,eligibility_unknown,eligibility_asof_session
                  from roster where score_month between ? and ?""",[int(year+'01'),int(year+'12')]).fetchall():
            check(date==asof and code not in all_months[date] and not(ok and unknown),'原月末判定')
            all_months[date][code]=2 if unknown else int(ok)
        ref=read(Path(files['index']['path']))
        check(ref['state_codes']=={'ELIGIBLE':1,'EXCLUDED':0,'UNKNOWN':2} and not ref['strict_known_at_proven'],'定义')
        na=len(ref['appointments'])
        with ZipFile(files['array']['path']) as z:
            symbols=struct.unpack('<'+str(width)+'q',numeric(z,'native','<i8',(width,),width*8))
            states=numeric(z,'state','|u1',(na,width),na*width)
            reason=numeric(z,'reason','|u1',(na,width),na*width)
            clock=numeric(z,'date','<U10',(na,),na*40).decode('utf-32-le')
        if head is None:
            head=symbols
            location={s:i for i,s in enumerate(symbols)}
        check(head==symbols and len(set(symbols))==width,'证券轴')
        for index,a in enumerate(ref['appointments']):
            d=a['observation_session']
            e=clock[index*10:index*10+10]
            check(d not in matrix_days and checks[d]['row_index']==index and e==a['decision_session']==decision[d]==checks[d]['decision']
              and a['actual_available_at'] is None and a['actual_published_at'] is None and not a['strict_known_at_proven']
              and a['qualification_asof_at']==a['quote_ready_at']==checks[d]['modeled_close']==cal[e].isoformat()
              and a['score_at']==(cal[e]+timedelta(seconds=1)).isoformat(),'日历时间')
            matrix_days.add(d)
            names={v:k for k,v in ref['reason_codes_by_decision_date'][e].items()}
            check(sorted(names)==list(range(len(names))),'资格理由')
            decode=bytes(2 if names.get(i,'').startswith('UNKNOWN_') else 1 if names.get(i)=='ELIGIBLE_VENDOR_RECONSTRUCTION'
                     else 0 if i in names else 255 for i in range(256))
            lo=index*width
            block=states[lo:lo+width]
            tags=reason[lo:lo+width]
            check(block==tags.translate(decode),'位置状态')
            for key,number in ref['state_codes'].items():
                check(block.count(number)==checks[d][key],'计数')
                scope[key]+=block.count(number)
            bucket=daily_rows[d]
            check({code for code,s in zip(symbols,block) if s==1}==bucket,'日频所有合资格证券')
            if d in ends:
                for code in monthly_rows[d]^bucket:
                    j=location[code]
                    delta='MONTH_ONLY' if code in monthly_rows[d] else 'DAY_ONLY'
                    reasons[delta,names[tags[j]]]+=1
                    changes.writerow((d,e,code,delta,names[tags[j]],len(actions[d].get(code,()))))
            for when,tag in ((d,'observation'),(e,'decision')):
                for code,refs_for_code in actions[when].items():
                    if code in bucket:
                        exposures[tag+'_rows']+=len(refs_for_code)
                        exposures[tag+'_positions']+=1
                        if when==e: daily.update((v,e,code) for v in refs_for_code)
                        else:
                            for v in refs_for_code: prior_hits.remove((v,d,code))
            if e in ends:
                model=all_months.pop(e)
                check(len(model)==width and monthly_rows[e]==bucket,'对齐后入选集合')
                aligned=bytes(model[code] for code in symbols)
                transition.update(zip(aligned,block))
                for code,ids in actions[e].items():
                    if code in bucket: monthly.update((v,e,code) for v in ids)
                seen+=1
        check(not all_months,'未核月末')
    check(not prior_hits and matrix_days==set(decision) and seen==132 and dict(scope)==audit['totals'],'覆盖')
    check(sum(transition.values())==2778864 and not any(a!=b and n for (a,b),n in transition.items()),'三状态差异')
    old={(i,d,int(s.split(':')[1])) for i,d,s in q('select * from read_parquet(?)',[str(BASE_REPORT.parent/'month56.parquet')]).fetchall()}
    check(monthly==old=={v for v in daily if v[1] in ends},'同资格日行动关联')
    changes_stream.flush()
    q("""copy (select * from read_csv(?,header=true,all_varchar=true) order by 1,3)
           to ? (format parquet,compression zstd)""",[str(folder/'候选差.csv'),str(folder/'候选差.parquet')])
    (folder/'候选差.csv').unlink()
    path=folder/'资格日行动.csv'
    with path.open('x',newline='') as f:
        w=csv.writer(f)
        w.writerow(['original_row','qualification_day','permaticker'])
        w.writerows(sorted(daily))
    check(set(q('select original_row,qualification_day::varchar,permaticker from read_csv(?,header=true)',[str(path)]).fetchall())==daily,'日期索引')
    q("""create temp view differences as select * from read_parquet('"""+str(folder/'候选差.parquet')+"')")
    diff=[list(r) for r in q("""select delta,count(*),countif(last_trade_exit_date=observation),
                    countif(affected::int>0),countif(eligibility_unknown)
                    from differences d join roster r on r.last_month_session=d.observation
                    and d.security_no::bigint=r.permaticker group by 1 order by 1""").fetchall()]
    check(sum(x[1] for x in diff)==sum(reasons.values()),'差异明细')
    return dict(checked_positions=sum(scope.values()),states=dict(scope),aligned_month_end=[[a,b,n] for (a,b),n in sorted(transition.items())],
          same_observation_changes=diff,reason_counts=[[*k,v] for k,v in sorted(reasons.items())],
          action_hits=dict(exposures),aligned_month_rows=len(monthly),matched_dates=seen,days=len(decision))

def run():
    guard(OUT,5<<30)
    cfg,audit,refs=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    fixed=save_new(OUT/'依据.json',refs)
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            with (folder/'候选差.csv').open('x',newline='') as stream:
                writer=csv.writer(stream)
                writer.writerow(['observation','daily_decision','security_no','delta','daily_reason','affected'])
                stats=run_check(db,cfg,audit,refs,folder,writer,stream)
            save_new(folder/REPORT.name,dict(binding=fixed,stats=stats,eligible=False,changed=0,
                      files={p.name:sha(p) for p in folder.iterdir() if p.is_file()}))
            folder.rename(FINAL)
    v=read(REPORT)
    check(v['binding']==fixed and all(sha(FINAL/k)==h for k,h in v['files'].items()),'回读')
    print(REPORT,sha(REPORT),v['stats'])
if __name__=='__main__':
    with external_output_lock(M/'资格时点对照.lock'):
        run()

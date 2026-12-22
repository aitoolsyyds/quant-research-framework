"""Q21: link verified physical changes to frozen research input references, including previously absent keys."""
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new,acquisition
from governance import WORK,PLAN,RULE,SNAP
from quote_check import checked_manifest
from normalize import connect
from version_stream_check import OUT as STREAM
from version_identity_check import PROOF as AUDIT
from gp_history_check import OUT as PRIOR,POLICY as BASE
from symbol_sources import archives,load_master
from vintage_restore import OUT as RESTORE
SCRIPT=Path(__file__)
OUT=WORK/'财报更新与历史输入复核'/sha(SCRIPT)[:16]
REPORT=OUT/'输入影响.json'
POLICY=dict(BASE,目标='检查所有财报物理变动中涉及毛利、收入、成本或资产的键，双向追查历史试算引用和可能新增的输入。',
    范围='D005 新旧物理版本、同主体及永久号的换码候选、2015至2025年132份历史月末试算及原事实表。',
    判断规则='先按原始完整键，再按永久号与申报主体对照。原件序号逐月反查。仅原先实际采用的分支可列已采用。对新侧独有的年季报另列有同号观察且日期不晚于观察日的上界。',
    修复边界='观察日重合只作后续查证范围。验收不填补缺行、不改可得时点、不重算因子、不把没有原引用视作没有新增影响。',
    独立验收='按旧分区原值、当前冻结分区、原版本差异及实际归档月度分支交叉复读。核对变动键双向覆盖及缺席键。',
    完成条件='每条已匹配原单据、两侧独有及代码变更均有独立分类和可查原始位置。保留新侧弱匹配、真实时点和经济口径问题。')
AMOUNTS=('gp','assets','revenue','cor')
def scope():
    receipt=PRIOR/'归档核对.json'
    raw=STREAM/'fundamentals.json'
    check(sha(receipt)=='c33f98f88a4a672eb91c39bb3ce1e4bb06177cf137ec013dd143484735c9188d'
        and sha(AUDIT)=='57ebc2c9edf2425f0c398393b84677c28bd577465321be8fd4c4515b5a666a72'
        and sha(raw)==read(AUDIT)['tables']['fundamentals']['archive'],'独立证据')
    r=read(receipt)
    check(r['version']==RULE and r['snapshot']==V and r['plan']==sha(PLAN) and all(sha(PRIOR/f)==h for f,h in r['refs'].items()),'归档任务')
    meta=read(PRIOR/'来源.json')
    check(len(meta['months'])==len(set(meta['months']))==132 and all(sha(Path(k))==v for k,v in meta['paths'].items()),'旧依据')
    tables=acquisition()['tables']
    for t in ['fundamentals','tickers','actions']:
        check(set(checked_manifest(t,tables))==set(meta['current'][t]),'冻结分区')
    return meta,dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,
        inputs={str(p):sha(p) for p in [receipt,raw,AUDIT,PRIOR/'来源.json',PRIOR/'差异逐键.json',SNAP]})

def compute(meta):
    pk=read(SNAP)['fundamentals']['pk']
    cols=[c for c in read(SNAP)['fundamentals']['fields'] if c not in pk]
    values=read(STREAM/'fundamentals.json')['changed']
    audits=read(AUDIT)['tables']['fundamentals']
    paired={j:i for i,j,num,issuer in audits['paired_indices']}
    paired_old={k:j for j,k in paired.items()}
    old={};new={};direct={};modes=Counter()
    for n,(k,state,_,_,_,_,mask) in enumerate(values):
        if state=='CHANGED':
            names=[f for f in AMOUNTS if mask[cols.index(f)]=='1']
            if names:direct[tuple(k)]=[n,names]
            modes[','.join(names) or 'other']+=1
        elif state=='OLD_ONLY':old[tuple(k)]=n
        elif state=='NEW_ONLY':new[tuple(k)]=n
    check(len(direct)==570 and sum(bool({'gp','assets'}&set(v)) for i,v in direct.values())==audits['impact']['gp_or_assets'],'分母')
    cfg=read(SNAP)['tickers']['fields']
    maps={}
    for label in ['base','snapshot']:
        m=load_master(archives('tickers')[label],cfg)
        maps[label]={r['ticker']:['SHARADAR:'+num,r['cik']] for (role,num),r in m.items() if role=='fundamentals'}
    changes=read(PRIOR/'差异逐键.json')
    byord={};delta=[]
    for row in changes:
        k=tuple(row[f] for f in pk)
        cat=row['category']
        names=[f for f in AMOUNTS if row[f]!=row[f+'_new']]
        if cat=='SYMBOL':
            i=old[k];j=paired_old[i]
            check(values[j][0]==[row['latest'],*k[1:]] and not names,'换码')
        elif cat=='NO_KEY':
            i=old[k];j=None
            check(i not in paired_old,'对侧仍有键')
        else:
            i,n=direct[k];j=i
            check(cat=='FIELD' and n==names,'原引用值差')
        check(maps['base'][k[0]][0]==row['security_id'] and row['ordinal'] not in byord,'原编号')
        entry=dict(key=list(k),category=cat,old_index=i,new_index=j,fields=names if j is not None else [],
          ordinal=row['ordinal'],security_id=row['security_id'],refs=[])
        delta.append(entry)
        byord[row['ordinal']]=entry
    base_ref=archives('fundamentals')['base']
    original=RESTORE/'fundamentals'/base_ref['digest']
    older=[]
    for y,h in read(original/'还原.json')['parts'].items():
        f=original/y/'回读.json'
        check(sha(f)==h,'旧值归档')
        if read(f)['stored']:
            p=f.parent/'旧行.parquet'
            check(sha(p)==read(f)['payload'],'旧值')
            older.append(str(p))
    with connect() as db:
        db.read_parquet(older,hive_partitioning=False).create_view('original')
        db.read_parquet(meta['old'],hive_partitioning=False).create_view('fact')
        db.read_parquet(meta['months'],hive_partitioning=False).create_view('obs')
        sql=db.execute
        fields=','.join('o.'+k for k in AMOUNTS)
        match=sql('select f.ordinal,f.security_id,o.ticker,o.dimension,o.date,o.reportperiod,'+fields+
            ' from original o join fact f using(ticker,dimension,date,reportperiod) where '+
            ' or '.join('o.'+k+' is distinct from f.'+k for k in AMOUNTS)).fetchall()
        check(not match,'基础原值不一致')
        joined=sql('select f.ordinal,f.ticker,f.dimension,f.date,f.reportperiod from original join fact f using(ticker,dimension,date,reportperiod)').fetchall()
        check(len({x[0] for x in joined})==len(joined),'一对一')
        relevant={n for n,*k in joined if tuple(k) in direct or tuple(k) in old}
        check(relevant==set(byord),'从版本变更反查历史事实')
        for branch,col in [('ARY','annual_ordinals'),('ARQ','quarter_ordinals')]:
            refs=sql('select l.ordinal,o.security_id,o.observation_date,o.route,o.exact is not null,o.reportperiod from obs o,unnest(o.'+
                col+') l(ordinal) where l.ordinal in ('+','.join(str(v) for v in sorted(byord))+') order by 1,2,3').fetchall()
            for num,s,d,route,valid,anchor in refs:
                r=byord[num]
                check(r['security_id']==s and r['key'][1]==branch,'分支')
                usage='NO_VALUE' if not valid else 'ALTERNATE' if branch!=route else 'CHOSEN' if anchor==r['key'][3] else 'EARLIER'
                r['refs'].append([d,usage])
        obs=defaultdict(list)
        for s,d in sql('select security_id,observation_date from obs order by 1,2').fetchall():obs[s].append(d)
        check(sum(map(len,obs.values()))==read(PRIOR/'归档核对.json')['summary']['observations'],'月末分母')
    inquiries=[];status=Counter();overlap=set()
    for k,n in new.items():
        t,dim,date,period=k
        if n in paired:label='RENAME_CANDIDATE'
        elif dim not in ('ARQ','ARY'):label='OTHER_DIMENSION'
        elif date>'2025-12-31':label='AFTER_WINDOW'
        elif t not in maps['snapshot']:label='NO_MASTER'
        else:
            sid,cik=maps['snapshot'][t]
            months=[v for v in obs.get(sid,[]) if v>=date]
            label='CANDIDATE' if months else 'NO_LATER_OBSERVATION'
            if months:
                overlap.update((sid,v) for v in months)
                inquiries.append(dict(index=n,key=list(k),id=sid,cik=cik,first=months[0],last=months[-1],count=len(months)))
        status[label]+=1
    refs=Counter(r['category'] for r in delta for d,label in r['refs'])
    chosen={(r['security_id'],d) for r in delta for d,label in r['refs'] if label in ('CHOSEN','EARLIER')}
    check(sum(status.values())==len(new) and sum(refs.values())==2713 and len(chosen)==353,'月末回查')
    return dict(direct_fields=dict(modes),affected=[dict(key=list(k),index=i,fields=f) for k,(i,f) in direct.items()],
        old_fact_count=len(joined),fact_delta=delta,references=dict(refs),chosen=len(chosen),new_key_counts=dict(status),
        new_candidates=inquiries,possible_overlapping_observations=len(overlap),eligible=False,corrected=0)

def run():
    guard(OUT,3<<30)
    meta,config=scope()
    details=compute(meta)
    check(scope()[1]==config,'证据漂移')
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,dict(**config,**details)),{k:v for k,v in details.items() if k not in ['fact_delta','affected','new_candidates']})
if __name__=='__main__':
    with external_output_lock(M/'需求状态.lock'):run()

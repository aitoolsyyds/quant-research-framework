"""Quarantined C-level replay of the historical venue error. No outcome data or executable list."""
from fractions import Fraction
from collections import defaultdict
from pathlib import Path
from center import O
from study_v31 import M, PINS, read, sha, pin, study, check
from diagnostic_v31 import source
from coverage_v31 import INDEX,MOM,GP,ROC
from research_qualification import FILES
from research_venue import FILES61,DIGESTS
from review_amounts import clean

CASE=M/'V3.1独立收益标签/0412f4a29057dec4/独立复验与端点缺口归因.json'
VENUE=FILES/'periods.parquet'
GM='SHARADAR:193197'
PINS.update({INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
             CASE:'c2d78fb7ffa7bb827b149cfe8285ef5c4ba0e12ad49f6600baa9a4414af61e80',
             VENUE:'acf1b071c37eaee33f4f73bee6ff2d527f0cc439b40eca0f925c56f67ca23262'})


def twice_ranks(values):
    ordered=sorted(values,key=values.get)
    ranks={}
    i=0
    while i<len(ordered):
        j=i+1
        while j<len(ordered) and values[ordered[j]]==values[ordered[i]]:
            j+=1
        ranks.update((sid,i+1+j) for sid in ordered[i:j])
        i=j
    return ranks


def observation(day,label,old,new):
    before=sorted(old,key=lambda k:(-old[k],k))
    after=sorted(new,key=lambda k:(-new[k],k))
    check(set(new)==set(old)-{GM} and len(after)>=20,'frozen roster')
    a,b=before[:20],after[:20]
    positions={s:i for i,s in enumerate(after)}
    return (day,label,len(old),len(new),before.index(GM)+1 if GM in old else None,
        len(set(b)-set(a)),sum(s!=t for s,t in zip(a,b)),sum(i!=positions[s] for i,s in enumerate(before) if s!=GM),
        sorted(set(a)-set(b)),sorted(set(b)-set(a)))


def prepare(db):
    q=db.execute
    source(db,CASE,'历史资格异议','disputes')
    for idx in (0,1,4):
        rel=FILES61[idx]
        p=O/'01_原始数据源/SEC/原始申报文件'/rel
        pin(p,DIGESTS[idx])
        rc=p.with_suffix(p.suffix+'.json')
        pin(rc,sha(rc))
        check(read(rc)['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and read(rc)['sha256']==DIGESTS[idx],'provenance')
        words=clean(p.read_text(errors='replace'))
        check(('Common Stock, $0.01 par value GM New York Stock Exchange' in words if idx!=1 else
              'Common Stock, $0.01 par value The Nasdaq Stock Market LLC' in words) and
              (idx==4 or 'November 17, 2026' in words),'filing')
    check(q("""select freq,count(*),count(distinct signal_day),countif(sid<>193197 or not in_frozen_roster)
         from disputes where issue='WRONG_VENUE' group by 1 order by 1""").fetchall()==[
         ('long',132,132,0),('short',2766,2766,0)],'issue coverage')
    check(q("""select count(*) from disputes d join read_parquet(?) v on v.security_id=?
         and d.signal_day>=v.valid_from::date and d.signal_day<v.valid_to::date and d.decision_day<v.valid_to::date
         where d.issue='WRONG_VENUE' and v.exchange_hint='NYSE'""",[str(VENUE),GM]).fetchall()==[(2898,)],'interval')
    paths=defaultdict(list)
    for src,m,f,h in q("""select source,month,result,result_sha256 from read_parquet(?)
          where source in (?,?,?) order by source,month""",[str(INDEX),MOM,GP,ROC]).fetchall():
        paths[src,m[:4]].append(pin(Path(f),h))
    check(len(paths)==33 and all(len(fs)==12 for fs in paths.values()),'batches')
    results=[]
    for year in sorted({y for s,y in paths}):
        monthly=defaultdict(list)
        for d,sid,v,g,exact in q("""select m.observation_date,m.security_id,m.modeled_return,g.modeled_ratio,g.exact
            from read_parquet(?) m join read_parquet(?) g using(observation_date,security_id,cutoff_utc)
            where m.release_state='HELD_CLOCK' and g.release_state='HELD_CLOCK'""",[paths[MOM,year],paths[GP,year]]).fetchall():
            monthly[d].append((sid,v,g,exact))
        for day,rows in monthly.items():
            a={sid:v for sid,v,g,ex in rows if v is not None}
            b={sid:Fraction(ex) for sid,v,g,ex in rows if g is not None}
            common=a.keys()&b.keys()
            for label,data in [('momentum_12_1_solo',a),('gross_profit_assets_solo',b),
                              ('momentum_12_1',{s:a[s] for s in common}),('gross_profit_assets',{s:b[s] for s in common})]:
                results.append(observation(day,label,data,{s:v for s,v in data.items() if s!=GM}))
            def blend(keys):
                x=twice_ranks({s:a[s] for s in keys})
                y=twice_ranks({s:b[s] for s in keys})
                return {s:x[s]+y[s] for s in keys}
            results.append(observation(day,'equal_weight',blend(common),blend(common-{GM})))
        days=defaultdict(dict)
        for day,sid,v in q("""select observation_date,security_id,modeled_roc_pct from read_parquet(?)
           where release_state='HELD_CLOCK' and modeled_roc_pct is not null""",[paths[ROC,year]]).fetchall():
            days[day][sid]=v
        for day,data in days.items():
            for label,sgn in [('roc10_trend',1),('roc10_reversal',-1)]:
                v={s:x*sgn for s,x in data.items()}
                results.append(observation(day,label,v,{s:x for s,x in v.items() if s!=GM}))
    q("""create temp table effects(signal_day date,variant varchar,n0 int,n1 int,old_position int,
       replaced int,changed_slots int,rank_changes int,leaving varchar[],entering varchar[],primary key(signal_day,variant))""")
    db.executemany('insert into effects values(?,?,?,?,?,?,?,?,?,?)',results)
    stats=q("""select variant,count(*),sum(n0),sum(n0-n1),countif(old_position<=20),countif(replaced>0),
        sum(replaced),sum(changed_slots),sum(rank_changes) from effects group by 1 order by 1""").fetchall()
    check({v:(n,k) for v,n,k,*_ in stats}=={v:(132,202507) for v in ('momentum_12_1','gross_profit_assets','equal_weight')}|
       {'roc10_trend':(2766,7246221),'roc10_reversal':(2766,7246221),
        'momentum_12_1_solo':(132,319203),'gross_profit_assets_solo':(132,210700)},'scored pools')
    check(not q("""select 1 from effects where variant<>'equal_weight'
        and replaced<>coalesce((old_position<=20)::int,0) limit 1""").fetchall(),'order conservation')
    return dict(columns=['variant','periods','scored','gm_scored','gm_top20','membership_days','seats','order_slots','rank_changes'],
         counts=[list(r) for r in stats]),[('市场归属敏感性','effects','variant,signal_day')]


if __name__=='__main__':
    study(__file__,'GM交易所误纳影响','C级隔离诊断。旧有值只作差异对照。GM历史市场错配的资格单独隔离，不删除原证券行。只计数并保留前20变动键。同池重新计算并列平均秩和等权次序，独立单项分列。未读后续收益、未出榜。',prepare,'03')

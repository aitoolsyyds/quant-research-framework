"""Compile the frozen History2 schedule without opening qualification or ARY payloads."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
import hashlib
import json
import os

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
ROOT=PIPE.parent
NUM=ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
D63=NUM/'D_四锚点参考节点与资格供给_v63'
SCHEDULE=PIPE/'cross26_qualification_shortcircuit_candidate/HISTORY2_192_PERIODS.json'
ACCEPTED=PIPE/'controller_checks/history2_real_v2_root_acceptance.json'
FIRST_NODES=PIPE/'history2_shared_201001_v1/shared/node_index.json'
V2=PIPE/'history2_checkpoint_runtime_v2/CODE_READY.json'
SOURCE_IDS=('OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility')
HIST='D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'
DELAYED='A66_A67_FIRST_NEXT_XNAS_SESSION_CLOSE_PLUS_ONE_CONDITIONAL'
XNAS='XNAS_COMMON_NATIVE_V2_1'
WAVE=('201002','201003')
PINS={
    SCHEDULE:'58aabfb47238bc1fccd3fb68e99471ad5f4c603964cd756cef603ecc806d0b28',
    ACCEPTED:'3b96b7e46abd729d042b38d4971161e88c4768a9ff7ce7c199e5226b218067e8',
    FIRST_NODES:'528979c5385fdc141e86ba6dac839f0145830ac09ac58f19f3385fb62a0d1e9c',
    V2:'468780bf6673f11bdecc95da478910b92b1ddf98ac3207768bb7f351e271d6f1',
    D63/'scope/prepared_readset.json':'ccd3ac08b006dd5e2b20e663eb2fd0239a1772212971213f0e851754025873dc',
}


def require(test,reason):
    if not test:
        raise ValueError(reason)


def wire(obj):
    return (json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def load(path,expected,ledger):
    raw=path.read_bytes()
    ref=dict(path=str(path),bytes=len(raw),sha256=sha(raw))
    require(ref['sha256']==expected,'PINNED_CONTROL_CHANGED:'+str(path))
    ledger.append(ref)
    return json.loads(raw)


def shift(p,n):
    yr,mo=divmod(int(p[:4])*12+int(p[4:])-1+n,12)
    return f'{yr:04d}{mo+1:02d}'


def key(p):
    return 'HISTORY:'+p


def stamp(value):
    t=datetime.fromisoformat(value)
    require(t.utcoffset() is not None,'AWARE_MODEL_CLOCK')
    return t


def graph(month):
    p=month['period']
    newest=key(p)
    ranks=[dict(rank=key(shift(p,-12*j)),lag=key(shift(p,-12*(j+1)))) for j in range(1,6)]
    rd=[key(shift(p,-j)) for j in range(12)]
    require(month['target_node']==newest and month['ranks']==ranks
            and month['candidate_rd_cohorts']==rd,'FROZEN_MONTHLY_ROLE_GRAPH')
    return newest,ranks,rd


def request(node):
    return {k:v for k,v in node.items() if k!='necessary_numeric_fields'} | dict(domain=XNAS,is_XNAS_roster=True)


def selected_ids(month,ids):
    """Derive the full output key census and 48 samples from a supplied adopted output mask."""
    ids=list(ids)
    require(all(type(n) is int and n>0 for n in ids) and len(set(ids))==len(ids)==month['target_count'],
            'EXACT_ELIGIBLE_OUTPUT_AXIS')
    ids.sort()
    require(len(ids)>=24,'EIGHT_RANK_STRATA_REQUIRE_24_NATIVE_CANDIDATES')
    native=[f'SHARADAR:{n}' for n in ids]
    p=month['period']
    salt='HISTORY2_201001_REPRESENTATIVE_V1' if p=='201001' else 'HISTORY2_FULL_PERIOD_REPRESENTATIVE_V1|'+p
    selected=[]
    for i in range(8):
        span=native[i*len(native)//8:(i+1)*len(native)//8]
        require(len(span)>=3,'FIXED_3_PER_STRATUM')
        selected+=sorted(span,key=lambda n:sha((salt+'|'+n).encode()))[:3]
    def keys(ary):
        return [[p,src,sid,month['clock']] for src in SOURCE_IDS for sid in ary]
    total=keys(native)
    require(len(total)==month['planned_keys'],'KEY_COUNT')
    return dict(period=p,output_ids=native,full_key_count=len(total),
                full_key_sha256=sha(wire(total)),sample_seed=salt,sample_keys=keys(sorted(selected)))


def build():
    ledger=[]
    h,root,first,v2,q=(load(p,s,ledger) for p,s in PINS.items())
    approved=load(Path(h['approved_output_schedule']['path']),h['approved_output_schedule']['sha256'],ledger)
    require(root['structure_keys']==5190 and root['independent_samples']==48 and root['differences']==0
            and root['native_overall']['exit']==0 and root['effects'] is False
            and v2['next_owned_readset']['originals_to_open']==0 and h['output_key_count']==979354,'FIRST_MONTH_IS_ONLY_ACCEPTED_REAL_WAVE')
    months=h['periods']
    require([m['period'] for m in months]==[shift('201001',i) for i in range(192)],'FULL_CALENDAR')
    nodes=h['history_nodes']
    known=set(h['node_reuse_keys'])
    firstset=set(first['nodes'])
    require(len(nodes)==264 and len(known)==69 and len(firstset)==18 and firstset<=known<=nodes.keys(),
            'EXACT_REFERENCE_NODE_PARTITION')
    required=defaultdict(list)
    jobs={}
    by_axis={m['period']:m for m in approved['months']}
    ranks_unique=set()
    for m in months:
        p=m['period']; target,ranks,rd=graph(m)
        aa=by_axis[p]
        node=nodes[target]
        require(m['clock']==aa['decision_at'] and m['observation']==aa['source_observation_day']==node['date_key']
                and m['delayed']==aa['next_session_date'] and stamp(m['clock'])==stamp(node['asof_at'])+timedelta(seconds=1)
                and m['target_count']==aa['eligible_natives'] and m['planned_keys']==m['target_count']*2,
                'EXACT_SOURCE_ROLE_TIME_AND_OUTPUT_AXIS')
        keys={target,*rd,*(k for edge in ranks for k in edge.values())}
        require(len(keys)==m['unique_reference_nodes']==18,'OWN_PERIOD_REFERENCE_DIMENSION')
        for hop in ranks:
            r,l=hop['rank'],hop['lag']
            require(stamp(nodes[l]['asof_at'])<stamp(nodes[r]['asof_at']),'EARLIER_LAG_WINDOW')
            required[r].append((p,'RANK_CURRENT',l))
            required[l].append((p,'RANK_LAG',r))
            ranks_unique.add((r,l))
        required[target].append((p,'TARGET_CARRIER',None))
        for r in rd:
            required[r].append((p,'RD_CURRENT_COHORT',None))
        delayed=dict(key='DELAYED:'+p,domain=XNAS,date_key=m['delayed'],observation=m['observation'],
                     asof_at=m['clock'],known_at_model=m['clock'],policy=DELAYED,is_XNAS_roster=True,
                     actual_published_at=None,actual_available_at=None)
        jobs[p]=dict(task=m,history=sorted(keys),delayed_output=delayed,
                     qualification_nodes_missing=sorted(keys-known),
                     same_first_witness_nodes=sorted(keys&firstset),
                     status='ACCEPTED_201001_REUSE' if p=='201001' else 'PENDING_CANDIDATE_NO_REAL_EXECUTION')
    require(set(required)==set(nodes) and sum(x['planned_keys'] for x in months)==979354,'FULL_SCOPE_CARDINALITY')
    by_node={}
    dates=set()
    for name,n in sorted(nodes.items()):
        require(n['policy']==HIST and n['actual_published_at'] is n['actual_available_at'] is None
                and stamp(n['known_at_model'])<stamp(n['asof_at']),'EXACT_CONDITIONAL_REFERENCE_CLOCK')
        dates.add(n['date_key'])
        by_node[name]=dict(request=request(n),roles=sorted({r[1] for r in required[name]}),
                           uses=required[name],numeric_fields=n['necessary_numeric_fields'],
                           qualification='D66_PINNED_REFERENCE' if name in known else 'D65_DERIVE_AND_CHECK',
                           witness='CHECK_FIRST_SNAPSHOT_EXACT_SUBSET' if name in firstset else 'BUILD_OWN_CUTOFF_WITNESSES')
    dates.update(x['delayed_output']['date_key'] for x in jobs.values())
    require(len(dates)==456,'ONE_PHYSICAL_RASTER_ROW_PER_DISTINCT_DATE')
    wc=set.union(*(set(jobs[p]['history']) for p in WAVE))
    rank_pairs=sorted({(e['rank'],e['lag']) for p in WAVE for e in jobs[p]['task']['ranks']})
    adjusted=Counter('pre2010' if n<key('201001') else 'in_formal_period' for n in set(nodes)-known)
    row_bytes=6578722+8482877+29+9686
    pending=979354-5190
    result=dict(status='REAL_NOT_RUN_BOUNDED_PLAN',
         pins=dict(controls=ledger,output_axis=h['approved_output_axis'],calendar=h['calendar'],
                   qualification_inputs=q['files_once']),source_ids=SOURCE_IDS,
         totals=dict(output_months=192,reference_nodes=264,output_keys=979354,already_accepted_keys=5190,
                     pending_keys=pending,known_d66_nodes=69,first_month_nodes=18,uncovered_d66_nodes=195,
                     needs_witness_outside_201001=246,unique_rank_pairs=len(ranks_unique),
                     history_and_delayed_raster_dates=len(dates),missing_d66_by_period=adjusted),
         first_wave=dict(months=WAVE,keys=sum(jobs[p]['task']['planned_keys'] for p in WAVE),
              samples=96,reference_union=len(wc),role_rank_pairs=rank_pairs,
              reference_d66_reuse=sorted(wc&known),reference_d65_needed=sorted(wc-known),
              reference_new_pre2010=sorted(n for n in wc-known if n<key('201001')),
              reference_new_formal=sorted(n for n in wc-known if n>=key('201001')),
              delayed_dates=[jobs[p]['delayed_output']['date_key'] for p in WAVE],
              qualification_date_upper=26,original_qualified_axis_rows_per_node=21052,production_enabled=False),
         budgets=dict(first_wave_worker_rss_bytes=2<<30,first_wave_worker_threads=2,
              first_wave_owned_output_cap_bytes=128<<20,disk_free_reserve_bytes=8<<30,
              first_snapshot_owned_inputs_once=dict(objects=717,bytes=38068922),
              first_snapshot_compute_observed_local_read=dict(objects=539,bytes=26242407),
              qualifier_prepared_payload_bytes=q['prepared_payload_exact_bytes'],
              qualifier_control_bytes=sum(v['bytes'] for k,v in q['files_once'].items()
                                          if k not in ('compressed_prepared_intervals','independent_monthly_anchor_bits')),
              source_raw_reads=0,first_accepted_derivative_payload_bytes=row_bytes,
              pending_naive_retention_estimate_bytes=(pending*row_bytes+5189)//5190,
              pending_naive_retention_estimate_basis='first-month per-key typed payload; forecast only, excludes logs and variable evidence',
              ))
    return result,{'months':jobs,'history_nodes':by_node}


def publish(path,obj):
    b=wire(obj)
    tmp=path.with_name(path.name+f'.{os.getpid()}.pending')
    with tmp.open('xb') as f:
        f.write(b)
        f.flush()
        os.fsync(f.fileno())
    os.link(tmp,path)
    tmp.unlink()


if __name__=='__main__':
    full,details=build()
    publish(HERE/'MONTH_NODE_PLAN.json',details)
    full['tasks_manifest']=dict(path=str(HERE/'MONTH_NODE_PLAN.json'),sha256=sha(wire(details)),bytes=len(wire(details)))
    publish(HERE/'FULL_PERIOD_PLAN.json',full)
    print(wire(dict(status=full['status'],totals=full['totals'],wave=full['first_wave'])).decode().strip())

"""Completed-log counters and READY mtime interval proxies; no profiling or factor computation."""
from pathlib import Path
import json,hashlib,collections,datetime
H=Path(__file__).resolve().parent;G=H.parent
def doc(p):return json.loads(Path(p).read_text())
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();s=p.stat();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=s.st_mtime_ns)
def save(name,v):
 with(H/name).open('x')as f:json.dump(v,f,ensure_ascii=False,indent=2)

def analyze_owner(root,plan,days):
 phasefiles=list((root/'native').glob('*/compute.exit.json'));assert len(phasefiles)==1;phase=phasefiles[0].parent;exit=doc(phase/'compute.exit.json');assert type(exit['native_exit'])is int and exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT'
 events=[json.loads(line)for line in(root/'SOURCE_EVENTS.jsonl').read_text().splitlines()];assert not any('time'in k or k in['at','timestamp']for e in events for k in e),'EVENTS_HAVE_CLOCK_FIELD_REVIEW_REQUIRED'
 saved=[(e['day'],e['source_id'])for e in events if e['stage']=='source_saved'];assert saved==[(d,sid)for d in days for sid in plan['sources']]
 allrefs={}
 for day in days:
  for f in(root/'canonical'/day).glob('*.READY.json'):
   r=doc(f);assert r['day']==day;allrefs[(day,r['source_id'])]=pin(f)
 assert set(allrefs)==set(saved);last=(phase/'compute.launch.json').stat().st_mtime_ns;rows=[]
 for day,sid in saved:
  ref=allrefs[(day,sid)];delta=(ref['mtime_ns']-last)/1e9;assert delta>=0;rows.append(dict(day=day,source_id=sid,ready_close_interval_seconds=delta,first_source_in_process=(len(rows)==0),ready=ref));last=ref['mtime_ns']
 span=sum(r['ready_close_interval_seconds']for r in rows);assert span<=exit['seconds']+3,'MTIME_NOT_CONSISTENT_WITH_NATIVE_WALL'
 perday=[]
 for day in days:
  rr=[r for r in rows if r['day']==day];receipt=doc(root/(day+'.DAY_NUMERICAL_SINK.json'));top=sorted(rr,key=lambda r:r['ready_close_interval_seconds'],reverse=True)[:8];perday.append(dict(day=day,source_count=len(rr),group_ready_wall_proxy_seconds=sum(r['ready_close_interval_seconds']for r in rr),top8=[{k:r[k]for k in ['source_id','ready_close_interval_seconds','first_source_in_process']}for r in top],cache_before=receipt['cache_before'],cache_after=receipt['cache_after'],trajectories=receipt['trajectory_count']))
 return dict(root=str(root),native_exit=pin(phase/'compute.exit.json'),event_log=pin(root/'SOURCE_EVENTS.jsonl'),exit=exit,days=perday,source_intervals=rows,proxy_total_seconds=span,not_operator_cpu_time=True)

def main():
 old=G/'technical_recursive_block248_three_dates_v1';p=doc(old/'PLAN.json');history=analyze_owner(old,p,p['days'])
 # Current completed Dec18 event log/receipt were losslessly archived after cold0.
 R=G/'technical_recursive77_recovery_queue_v3';P=G/'technical_recursive77_block_queue_v1';D=P/'scopes/block_240/days/2024-12-18';cleanup=doc(D/'CLEANUP.json');meta_plan=doc(cleanup['metadata_plan']['path']);import sys;sys.path.insert(0,str(G/'technical_recursive77_metadata_container_v1'));import container as C;C.MAX_MEMBERS=400;m=C.Metadata(cleanup['container'],meta_plan);current=doc(D/'NUMERICAL_RESULT.json');dayref=current['days'][0]['receipt'];rel=str(Path(dayref['path']).relative_to(D));receipt=m.doc(rel);e=doc(D/'native/recursive77.109467.block_240.20241218/compute.exit.json');assert type(e['native_exit'])is int and e['native_exit']==0
 report=dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='READONLY_COMPLETED_LOG_TIMING_PROXIES_AND_ORIGINAL_REUSE_COUNTERS_NOT_SPEEDUP_BENCHMARK',exact_per_operator_wall_available=False,reason='SOURCE_EVENTS has sequence/RSS only, no wall/monotonic timestamps. READY mtimes are end-of-source upper-envelope intervals including operator+normalization+serialization+fsync+inter-source work; first includes setup.',completed_three_day_native_seconds=history['exit']['seconds'],historical_day_proxies=history['days'],completed_current_partial_day=dict(day='2024-12-18',native_seconds=e['seconds'],inherited_sources=69,inherited_keys=94,new_sources=8,new_keys=13,cache_before=receipt['cache_before'],cache_after=receipt['cache_after'],trajectory_count=receipt['trajectory_count'],own_native_exit=pin(D/'native/recursive77.109467.block_240.20241218/compute.exit.json')),proposed_single_change=dict(name='TWO_ENDPOINT_MICROBATCH_ORIGINAL_SINGLE_REUSE_CONTEXT',basis='Original old3 retained one using_reuse context across three descending endpoints; counters directly show later endpoints hit existing HT/RSI/STC trajectories instead of rebuilding.',scope='only execution date view cardinality within original block, same full history/seed/window/input pins, original compute+storage cumulative7200 and original year256/totalRSS1GiB; no change to active pilot',not_guaranteed='two endpoint canonical raw peak and pooled RSS must be separately bounded under current free bytes; current single-date split was necessary for peak control',validation='isolated two already-defined endpoints metadata/captured-C131 frontdoor, real original SourceScope match, full107/day original Reader/canonical/rawbits and fixed gold, build/hit counter differences plus actual native wall/RSS/temporary bytes; no prediction of speed before this test'),durable_cross_process_cache=dict(existing=False,reason='Original Reuse.trajectories has only in-memory get/using_reuse; context finally restores rt methods. No export/import of HT/STC full state/RSI ctypes outputs in inspected original candidate. Existing output rows/certificates are not a declared trajectory checkpoint.',recommendation='Do not substitute factor outputs as cache or serialize arbitrary runtime objects; not the smallest presently supported change.'),limitations=['Source wall proxy is one historical successful run under uncontrolled co-running load, not CPU attribution or an A/B benchmark','Counters measure kernel build input bars, not all normalization/export/JSON work','Current active Dec17 is not treated as a complete timing sample'],active_pilot_terminal=(P/'PILOT_TERMINAL.json').exists(),active_failed=(P/'FAILED.json').exists(),formula_calls=0,new_quote_inputs=0,process_attached=False,active_source_modified=False)
 save('REPORT.json',report);save('HISTORICAL_SOURCE_INTERVALS.json',history);print(json.dumps({k:report[k]for k in ['completed_three_day_native_seconds','historical_day_proxies','completed_current_partial_day','active_pilot_terminal','active_failed']},ensure_ascii=False))
if __name__=='__main__':main()

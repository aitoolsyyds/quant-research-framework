"""D-owned clock-only regressions; no full old test suite or source body reads."""
from pathlib import Path
from copy import deepcopy
import sys,json,os,importlib.util,importlib.machinery,time,resource
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;C=R.parent/'C_横截面时钟缓存修复_v38';OLD=R.parent/'C_横截面34共享上下文_v36';PROJECT=R.parents[3]
allowed={Path(x['path']).resolve()for x in json.loads((OLD/'input_bindings.json').read_text())['pure_kernels']};reads=set();writes=set()
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve();write=bool(args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
 if not p.is_relative_to(PROJECT)or p.is_relative_to(PROJECT/'.venv-qlib'):return
 if write:
  if not p.is_relative_to(R):raise RuntimeError('WRITE_OUTSIDE_D34:'+str(p))
  writes.add(str(p));return
 if not(p.is_relative_to(R)or p.is_relative_to(C)or p.is_relative_to(OLD)or p in allowed):raise RuntimeError('UNAUTHORIZED_DATA_READ:'+str(p))
 reads.add(str(p))
original=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,name):
 p=Path(loader.path).resolve()
 if p.is_relative_to(C)or p.is_relative_to(OLD)or p.is_relative_to(R)or p in allowed:return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return original(loader,name)
importlib.machinery.SourceFileLoader.get_code=source_only;sys.addaudithook(audit);sys.path.insert(0,str(C))
import component as patched
sys.path.insert(0,str(OLD));from artificial_fixtures import fixture,row;sys.path.remove(str(OLD))
sp=importlib.util.spec_from_file_location('d34_old_public_c36',OLD/'component.py');legacy=importlib.util.module_from_spec(sp);sys.path.insert(0,str(OLD));sp.loader.exec_module(legacy);sys.path.remove(str(OLD))

def run():
 started=time.monotonic();checks=[];evidence={}
 def check(name,ok):assert ok,name;checks.append(name)
 def calc(m,sid,dto):return m.calculate(m.request(sid),dto)
 def keyed(out):return {(r['security_id'],r['period_id']):r for r in out['rows']}
 def comparable(r):return {k:v for k,v in r.items()if k!='execution_version'}
 x=fixture();x['schedules']=x['schedules'][-1:];t=259;p0,p1=x['ids'][:2];late=x['schedules'][0]['signal_available_at'];ready=x['calendar'][t]['input_ready_at'];row(x,p0,t)['fields']['high']['available_at']=late
 full=keyed(calc(patched,'FORMULAIC101:022',x));reversed_dto=deepcopy(x);reversed_dto['schedules'][0]['output_ids'].reverse();rev=keyed(calc(patched,'FORMULAIC101:022',reversed_dto))
 for key,r in full.items():
  expected=patched.clock(late if key[0]==p0 else ready).isoformat();check('022 exact clock '+key[0],r['latest_input_available_at']==expected);check('022 output-order all fields '+key[0],comparable(r)==comparable(rev[key]))
  one=deepcopy(x);one['schedules'][0]['output_ids']=[key[0]];single=keyed(calc(patched,'FORMULAIC101:022',one));check('022 single equals batch '+key[0],comparable(r)==comparable(single[key]))
 check('old D33 literal raw retained',full[p1,x['schedules'][0]['period_id']]['raw']==-1.6848130683757754)
 evidence['022']=dict(full=list(full.values()),reversed=list(rev.values()),literal_expected_common_clock=ready,literal_expected_p0_clock=late)
 # Required actual CS C time cannot be discarded just to eliminate the local-clock leak.
 required=deepcopy(x);row(required,p0,t)['fields']['close']['available_at']=late
 held=calc(patched,'FORMULAIC101:022',required);check('required rank close later than history-ready remains held',all(r['status']=='HELD'and r['raw']is None for r in held['rows']))
 # Isolate node traces and preserve caller refs/max, nested node pool timing and cache hits.
 ctx=patched.Context(x);ctx.reset(x['schedules'][0]['period_id']);op=patched.frozen.Seven(ctx);local=('LOCAL',0,'prefix');sentinel={'available_at':late,'locator':'ARTIFICIAL:LOCAL_ONLY'};ctx.refs={local:sentinel};ctx.max_clock=patched.clock(late)
 op.ranked('past_fields_current_pool',t,lambda p:ctx.leaf(p,t-1,'close'))
 unknown,refs,nodeclock=op.traces['past_fields_current_pool',t];poolclock=patched.clock(x['pools'][t]['known_at']);check('current rank pool exact clock retained despite lagged leaves',nodeclock==poolclock);check('local prefix ref not cached',local not in refs);check('outer aggregate local clock retained',ctx.max_clock==patched.clock(late));check('outer local ref retained',ctx.refs[local]==sentinel)
 ctx.refs={};ctx.max_clock=None;ctx.unknown=[];op.ranked('past_fields_current_pool',t,lambda p:999)
 check('cache hit exact node-only clock',ctx.max_clock==poolclock);check('cache hit exact node-only refs',ctx.refs==refs)
 op.ranked('current_open',t,lambda p:ctx.leaf(p,t,'open'));now_unknown,now_refs,nowclock=op.traces['current_open',t]
 check('distinct node current leaves exact ready',nowclock==patched.clock(ready));check('nodes distinct ref sets',set(refs)!=set(now_refs));ctx.refs={};ctx.max_clock=None;op.ranked('past_fields_current_pool',t,lambda p:999);check('earlier cached node not polluted by later node',ctx.max_clock==poolclock and ctx.refs==refs)
 ctx.refs={};ctx.max_clock=patched.clock(late)
 op.ranked('outer_nested',t,lambda p:op.ranked('inner_past',t-1,lambda q:ctx.leaf(q,t-1,'open')).get(p))
 inner=op.traces['inner_past',t-1];outer=op.traces['outer_nested',t]
 check('nested past node clock exact',inner[2]==patched.clock(x['calendar'][t-1]['input_ready_at']));check('nested outer current pool exact',outer[2]==poolclock);check('nested cache refs exclude local prefix',local not in inner[1]and local not in outer[1]);check('nested caller later clock preserved',ctx.max_clock==patched.clock(late))
 # Unknown must replay only on its own node, with the full unknown field ref kept.
 u=fixture(nids=6,nperiods=210);u['schedules']=u['schedules'][-1:];ut=209;up=u['ids'][0];cell=row(u,up,ut)['fields']['close'];cell['value']=None;cell['state']='CACHE_GAP';uc=patched.Context(u);uc.reset(u['schedules'][0]['period_id']);uo=patched.frozen.Seven(uc)
 ur=uo.ranked('unknown_close',ut,lambda p:uc.leaf(p,ut,'close'));trace=uo.traces['unknown_close',ut];check('unknown rank all values held',all(v is None for v in ur.values())and bool(trace[0]));check('unknown leaf ref retained',trace[1][up,ut,'close']['state']=='CACHE_GAP')
 uc.refs={};uc.max_clock=None;uc.unknown=[];uo.ranked('good_open',ut,lambda p:uc.leaf(p,ut,'open'));check('separate clean node unknown not leaked',not uc.unknown)
 uc.refs={};uc.max_clock=None;uc.unknown=[];uo.ranked('unknown_close',ut,lambda p:999);check('unknown reason exact cache replay',uc.unknown==trace[0]);check('unknown refs exact cache replay',uc.refs==trace[1]);check('unknown node clock exact cache replay',uc.max_clock==trace[2])
 evidence['nodes']=dict(past_node_clock=nodeclock.isoformat(),pool_clock=poolclock.isoformat(),past_refs=len(refs),nested_inner_clock=inner[2].isoformat(),nested_outer_clock=outer[2].isoformat(),unknown_reasons=trace[0],unknown_refs_count=len(trace[1]))
 # MomRev consumes historical prices but CURRENT reference membership: required clock is current pool qualification.
 monthly=fixture('monthly',20,40);oldrows=keyed(calc(legacy,'OSAP:2026.10:MomRev',monthly));newrows=keyed(calc(patched,'OSAP:2026.10:MomRev',monthly));diffs=[]
 for key,r in newrows.items():
  q=next(q for q in monthly['schedules']if q['period_id']==r['period_id']);at=q['asof_index'];pools=[monthly['pools'][at]['known_at']];selected=[]
  for member in monthly['pools'][at]['members']:
   for a,b in [(at-6,at-1),(at-37,at-13)]:
    for ti in range(a,b+1):selected.append(row(monthly,member,ti)['fields']['price_index']['available_at'])
  expected=max(map(patched.clock,pools+selected));changed=[k for k in r if r[k]!=oldrows[key][k]]
  check('MomRev independent actual dependencies exactclock '+str(key),r['latest_input_available_at']==expected.isoformat());check('MomRev only clock/version fields '+str(key),set(changed)=={'latest_input_available_at','execution_version'});diffs.append(dict(security_id=key[0],period=key[1],old=oldrows[key]['latest_input_available_at'],new=r['latest_input_available_at'],expected=expected.isoformat(),pool=max(map(patched.clock,pools)).isoformat(),latest_price=max(map(patched.clock,selected)).isoformat()))
 check('exactly40 MomRev metadata changes',len(diffs)==40)
 # Make a genuine current membership clock later (but still eligible), holding prices fixed.
 later=deepcopy(monthly)
 for q in later['schedules']:later['pools'][q['asof_index']]['known_at']=later['calendar'][q['asof_index']]['input_ready_at']
 changed=calc(patched,'OSAP:2026.10:MomRev',later)
 for r in changed['rows']:
  q=next(q for q in later['schedules']if q['period_id']==r['period_id']);expected=later['pools'][q['asof_index']]['known_at'];check('MomRev poolclock shift necessity '+r['security_id']+r['period_id'],r['latest_input_available_at']==patched.clock(expected).isoformat()and r['raw']==newrows[r['security_id'],r['period_id']]['raw'])
 # A future required qualification remains HELD, without tolerance widening.
 future=deepcopy(monthly);ft=39;future['pools'][ft]['known_at']='2099-01-01T00:00:00Z';fr=calc(patched,'OSAP:2026.10:MomRev',future);check('MomRev future qualification held',all(r['status']=='HELD'for r in fr['rows']if r['period_id']==future['calendar'][ft]['period_id']))
 summary=dict(status='PASS_BOUNDED_INDEPENDENT_CLOCK_DELTA_PENDING_CONTROLLER',checks=len(checks),check_names=checks,old022_case_fixed=True,MomRev40_independent_exact_clocks=True,full_old_suites_rerun=False,seconds=time.monotonic()-started,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_Beta_reads=0)
 (R/'result.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');(R/'clock_evidence.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2)+'\n');(R/'MomRev40.json').write_text(json.dumps(diffs,ensure_ascii=False,indent=2)+'\n');(R/'runtime_audit.json').write_text(json.dumps(dict(project_reads=sorted(reads),writes=sorted(writes),not_OS_sandbox=True),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in summary.items()if k!='check_names'}))
if __name__=='__main__':run()

"""Explicitly SYNTHETIC clock-only equivalence. No REAL constructors/data/math."""
from pathlib import Path
from datetime import datetime
import json,hashlib,ast,os,resource
H=Path(__file__).resolve().parent
source=H.parent.parent/'D_REAL统一计算入口_v46/history_facade.py'
proposal=H/'history_facade_clock_proposal.py'
def funcs(path):
 tree=ast.parse(path.read_text());keep=[x for x in tree.body if isinstance(x,(ast.Import,ast.ImportFrom))or isinstance(x,ast.FunctionDef)and x.name in ['at','latest']]
 ns={};exec(compile(ast.Module(body=keep,type_ignores=[]),str(path),'exec'),ns);return ns
old,new=funcs(source),funcs(proposal)
checks=[]
def ck(name,a,b):
 assert a==b,(name,a,b);checks.append(name)
def old_rank(pool,ranks,refs):
 times=list(pool)
 for part,error,used,clocks in ranks:times+=clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]
 return old['latest'](times+[r.get('clock')for r in refs]+[r.get('known_at')for r in refs])
def summary(ranks):return new['latest']([x for part,error,used,clocks in ranks for x in clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]])
def new_rank(pool,rmax,refs):return new['latest'](list(pool)+[rmax]+[r.get('clock')for r in refs]+[r.get('known_at')for r in refs])
Z='2020-12-31T20:00:00Z';EQUAL='2020-12-31T15:00:00-05:00';EARLY='2019-12-31T20:00:00+00:00';FUTURE='2021-01-05T21:00:00+00:00'
cases=[('empty',[],[],[]),('none',[None],[({},None,[{'clock':None,'known_at':None}],[None])],[]),('equal_pool_first',[EQUAL],[({},None,[{'clock':Z}],[EARLY])],[]),('equal_rank_clock_first',[],[({},None,[{'clock':EQUAL,'known_at':Z}],[Z])],[]),('local_future',[EARLY],[({},None,[{'clock':Z}],[])],[{'clock':FUTURE}]),('global_future',[EARLY],[({},'HELD_UNKNOWN',[{'clock':FUTURE,'known_at':Z}],[EARLY])],[{'clock':None}]),('duplicate_refs',[Z],[({},None,[{'clock':Z,'known_at':Z}]*3,[Z])],[{'known_at':Z}])]
for name,p,r,refs in cases:
 a=old_rank(p,r,refs);b=new_rank(p,summary(r),refs);ck(name,a,b)
 signal=datetime.fromisoformat('2021-01-04T21:00:00+00:00')
 ck(name+' future decision',bool(a and old['at'](a)>signal),bool(b and new['at'](b)>signal))
# Twelve synthetic cohort groups; each summary reused by many distinct local carriers.
rd={m:({},None,[{'clock':EARLY,'known_at':Z},{'clock':EQUAL,'known_at':None}],[None,EARLY])for m in range(12)}
cache={}
for m in range(12):
 part,error,used,clocks=rd[m]
 for i in range(7):
  pool=[EQUAL]if i%2 else[EARLY];refs=[{'clock':FUTURE if i==6 else Z,'known_at':None}]
  a=old['latest'](pool+clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]+[r.get('clock')for r in refs]+[r.get('known_at')for r in refs])
  if m not in cache:cache[m]=new['latest'](clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used])
  b=new['latest'](pool+[cache[m]]+[r.get('clock')for r in refs]+[r.get('known_at')for r in refs]);ck('RD repeated cohort %s target%s'%(m,i),a,b)
# Exact old-vs-proposed local diff reconstruction guards mathematical/state/notice expressions.
s=source.read_text();t=proposal.read_text()
expected=s.replace(' out=[]\n with localcontext()as dc:',' out=[]\n rank_clock_ready=False;rank_clock=None;rd_clock_max={}\n with localcontext()as dc:')
expected=expected.replace("    for part,error,used,clocks in ranks:times+=clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]","    if not rank_clock_ready:\n     rank_clock=latest([x for part,error,used,clocks in ranks for x in clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]])\n     rank_clock_ready=True\n    times +=[rank_clock]")
expected=expected.replace("     base=m.k.month(carrier['reportperiod'])+6;part,error,used,clocks=ctx.rdcohort(base);times+=clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used];reason=error;item=part.get(sid)","     base=m.k.month(carrier['reportperiod'])+6;part,error,used,clocks=ctx.rdcohort(base)\n     if base not in rd_clock_max:rd_clock_max[base]=latest(clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used])\n     times +=[rd_clock_max[base]];reason=error;item=part.get(sid)")
ck('only three exact clock aggregation replacements',expected,t)
# Synthetic parse operation count, not a wall-time/REAL performance claim.
counts={'old':0,'new':0}
for name,ns in [('old',old),('new',new)]:
 base=ns['at']
 def counted(x,_base=base,_name=name):counts[_name]+=1;return _base(x)
 ns['at']=counted
ranks=[({},None,[{'clock':EARLY,'known_at':Z}for _ in range(17)],[EARLY,EQUAL])for _ in range(5)]
rmax=summary(ranks)
for i in range(2590):
 ck('synthetic target '+str(i),old_rank([EARLY],ranks,[{'clock':Z}]),new_rank([EARLY],rmax,[{'clock':Z}]))
ck('summaries drop no clock ties',summary([({},None,[{'clock':EQUAL}],[Z])]),Z)
assert counts['new']<counts['old'];checks.append('synthetic parse count reduced')
result={'status':'PASS_SYNTHETIC_CLOCK_AGGREGATION_ONLY_NOT_REAL_RECOVERY','PID':os.getpid(),'actual_exit':0,'checks':len(checks),'parse_calls':counts,'new_cache_scope':'single calculate invocation; rank5 once; RD by actual cohortbase','names':checks[:14]+checks[-4:],'REAL_body_reads':0,'REAL_math_calls':0,'real_context_constructors':0,'limitations':['No actual REAL context or full dispatcher invoked','No end-to-end runtime or RSS saving measured','No assertion that this caused v3 unknown exit','Full facade/protocol integration remains future adoption/independent QA'],'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
(H/'artificial_clock_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:result[k]for k in ['status','PID','checks','parse_calls']}))

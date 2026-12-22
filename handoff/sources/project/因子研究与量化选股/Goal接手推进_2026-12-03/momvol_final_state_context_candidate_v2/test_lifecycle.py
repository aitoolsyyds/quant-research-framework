"""Artificial native queue lifecycle schema, no own collection or gate runs."""
from pathlib import Path
import tempfile,json,copy
import lifecycle as l
H=Path(__file__).resolve().parent;G=H.parent
plan=json.loads((G/'momvol_own_bound_full_v1/PLAN.json').read_bytes())
def write(p,x):p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(x))
def reject(fn):
 try:fn()
 except(ValueError,AssertionError,KeyError):return
 raise AssertionError('EXPECTED_LIFECYCLE_REJECTION')
with tempfile.TemporaryDirectory()as d:
 own=Path(d).resolve()/'own';own.mkdir();write(own/'RELEASE.json',{'artificial':True});write(own/'PLAN.json',plan);attempt=own/'attempts/1796339805307551000_94323';sp=attempt/'STARTED.json';identity=[94323,'a'*64];write(sp,dict(pid=94323,identity=identity,release=l.pin(own/'RELEASE.json')));dispatch=own/'ROOT_FULL_DISPATCH.json';write(dispatch,dict(pid=94323,lstart='ARTIFICIAL_NATIVE_LSTART',argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(own/'run.py'),'run']));binding=dict(dispatch=l.pin(dispatch),started=l.pin(sp),pid=94323,identity=identity,release=l.pin(own/'RELEASE.json'),observed_live_identity=identity,observed_ps_lstart='ARTIFICIAL_NATIVE_LSTART')
 records=[dict(bucket=b['bucket'],batch=i,keys=n,counts={'HELD':n},artifacts=[])for b in plan['buckets']for i,n in enumerate(b['batch_counts'])];reuse=dict(keys=[[1,f'2000-{i:02d}']for i in range(1,13)],counts={'HELD':12});term=dict(status='ALL64_MOMVOL_OWN_BOUND_CANDIDATES_NATIVE_CHECKED_NOT_FINAL_FACTOR',keys=489677,counts={'HELD':489677},records=records,reused12=reuse,formal_credit=0,final_factor_certified=False);tp=attempt/'TERMINAL.json'
 reject(lambda:l.complete_terminal(own,binding));write(attempt/'BOUNDED_STOP.json',{'status':'BOUNDED_VERIFIED_BATCH_LIMIT_REACHED_NOT_FULL_SCOPE'});reject(lambda:l.complete_terminal(own,binding));(attempt/'BOUNDED_STOP.json').unlink();write(tp,term);actual=l.complete_terminal(own,binding);assert actual['terminal']==l.pin(tp)and actual['started']==l.pin(sp)and not(own/'TERMINAL.json').exists()
 coll=dict(complete=True,keys=489677,counts=term['counts'],records=[r|{'native':{'fixture_only':True}}for r in records],reused12=reuse,waiting=[],errors=[]);l.bind_collection(actual,coll)
 reject(lambda:l.bind_collection(actual,coll|{'keys':489676}));reject(lambda:l.bind_collection(actual,coll|{'waiting':[{'bucket':63}]}));reject(lambda:l.bind_collection(actual,coll|{'reused12':reuse|{'counts':{'HELD':11}}}))
 for file in ['BOUNDED_STOP.json','TERMINAL_FAILED.json']:
  write(attempt/file,{'status':'FAILURE_OR_STOP_NOT_FULL'});reject(lambda:l.complete_terminal(own,binding));(attempt/file).unlink()
 for change in [dict(status='FAILURE_PRESERVED_REMAINING_UNSTARTED'),dict(keys=489676),dict(records=records[:-1]),dict(records=records[:-1]+[records[0]]),dict(counts={'HELD':489676})]:
  write(tp,term|change);reject(lambda:l.complete_terminal(own,binding));write(tp,term)
 # unrelated old bounded attempt is excluded, not adopted as full completion.
 old=own/'attempts/old_91567';write(old/'STARTED.json',dict(pid=91567,identity=[91567,'b'*64],release=binding['release']));write(old/'BOUNDED_STOP.json',{'status':'BOUNDED_VERIFIED_BATCH_LIMIT_REACHED_NOT_FULL_SCOPE'});assert l.complete_terminal(own,binding)['terminal']==l.pin(tp)
 duplicate=own/'attempts/duplicate_94323';write(duplicate/'STARTED.json',l.doc(sp));write(duplicate/'TERMINAL.json',term);reject(lambda:l.complete_terminal(own,binding));(duplicate/'TERMINAL.json').unlink();(duplicate/'STARTED.json').unlink()
 bad=copy.deepcopy(binding);bad['identity']=[94323,'c'*64];reject(lambda:l.complete_terminal(own,bad));bad=copy.deepcopy(binding);bad['observed_ps_lstart']='WRONG_START';reject(lambda:l.complete_terminal(own,bad))
print(json.dumps(dict(status='ACTUAL_ATTEMPT_TERMINAL_SCHEMA_UNIQUE_OWNER_START_PINS_525_PLUS12_FIXTURES_PASSED',real_collect_calls=0,own_recomputed=False,effects=False)))

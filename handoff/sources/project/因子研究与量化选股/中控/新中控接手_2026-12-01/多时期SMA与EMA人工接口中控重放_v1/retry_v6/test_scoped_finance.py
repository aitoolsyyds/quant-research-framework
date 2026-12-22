"""ARTIFICIAL year/4Q selection, same-report priority, no stale-good fallback."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
from copy import deepcopy
import hashlib,json,os,time,resource,subprocess,sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6')
from api import H,Registry,calculate_batch,PROJECT
AUTH={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6/approved_artificial_roots_v1.json', 'bytes': 1192, 'sha256': '56d15d8d7f3583aaf65690b4a412fbf3c5a3acded27219d7546df4322e04329e'}
from prepared_finance import FIELDS
F=Path(__file__).resolve().parent/'artificial_finance';F.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def nextclock(day):
 d=day+timedelta(days=1)
 while d.weekday()>=5:d+=timedelta(days=1)
 return datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc).isoformat()
r=Registry();sid='JKP153:ebit_sale';rt=r.routes(sid)[0];call=r.call(sid,source_version=r.data['records'][sid]['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters']);ids=['ARTIFICIAL:910001','ARTIFICIAL:910002']
scores=[dict(period_id='201904',observation_cutoff='2019-04-30',signal_at='2019-05-01T21:00:00+00:00'),dict(period_id='201907',observation_cutoff='2019-07-31',signal_at='2019-08-01T21:00:00+00:00')]
scope=dict(version='ARTIFICIAL_SCOPED_CONTEXT_V1',origin='ARTIFICIAL',security_ids=ids,observation_start='2018-03-31',observation_end='2019-06-30',signal_schedule=scores,input_frequency='fiscalreport',score_frequency='monthly',warmup=dict(mode='FISCAL_MONTHGRID',window_units='calendar_months',seed_start=None,missing_policy='LATEST_ASOF_THEN_QUALITY_STRICT4Q'),price_basis='NOT_PRICE',unit='USD_ISSUER_AMOUNTS_NO_FX',clock_model_id='ARTIFICIAL_AR_DATE_ONLY_PLUS4_MONTH_MODEL',pool_binding=None)
rows=[]
for k,identity in enumerate(ids):
 for i,rp in enumerate(['2018-03-31','2018-06-30','2018-09-30','2018-12-31','2019-03-31']):
  d=date.fromisoformat(rp);pub=d+timedelta(days=30)
  rows.append(dict(security_id=identity,dimension='ARQ',reportperiod=rp,fiscalperiod=rp[:4]+'-Q'+str((d.month+2)//3),public_date=pub.isoformat(),assumed_available_at=nextclock(pub),actual_published_at=None,currency='USD',values={'ebit':str(10+i+k*3),'revenue':str(100+i*10+k*20)},quality={'ebit':'VALID','revenue':'VALID'},source_ordinal=len(rows),snapshot_id='ARTIFICIAL_FINANCE_V1'))
 rp='2018-12-31';pub=date(2019,2,20);rows.append(dict(security_id=identity,dimension='ARY',reportperiod=rp,fiscalperiod='2018-FY',public_date=pub.isoformat(),assumed_available_at=nextclock(pub),actual_published_at=None,currency='USD',values={'ebit':str(70+k*7),'revenue':str(1000+k*100)},quality={'ebit':'VALID','revenue':'VALID'},source_ordinal=len(rows),snapshot_id='ARTIFICIAL_FINANCE_V1'))
def make(name,source,sc=scope):
 d=F/name;d.mkdir(exist_ok=True);p=d/'input.json';put(p,source);m=dict(schema='SUPPLIED_PREPARED_FINANCE_V1',origin='ARTIFICIAL',snapshot_id='ARTIFICIAL_FINANCE_V1',scope=sc,columns=FIELDS,rows=len(source),payload=pin(p),field_units={f:dict(unit='USD_NATIVE_ISSUER',scale_power10=0,currency='USD')for f in ['ebit','revenue']});mp=d/'manifest.json';put(mp,m);return pin(mp)
def compare(actual,expected):
 assert len(actual)==len(expected);keys={(x.security_id,x.period_id)for x in actual};assert keys==set(expected)
 for x in actual:
  value=expected[x.security_id,x.period_id]
  if value is None:assert x.raw_value is None
  else:
   assert isinstance(x.raw_value,Decimal)
   with localcontext()as ctx:ctx.prec=100;exact=Decimal(value.numerator)/Decimal(value.denominator);assert abs(x.raw_value-exact)<Decimal('1e-70')
  assert x.latest_input_available_at==next(s['signal_at']for s in scores if s['period_id']==x.period_id)
start=time.monotonic();binding=make('base_input',rows);expected={(identity,s['period_id']):Fraction(7,100)if s['period_id']=='201904'else Fraction(50+k*12,500+k*80)for k,identity in enumerate(ids)for s in scores};actual,rr=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'whole'),resume=False),registry=r);compare(actual,expected);checks=[dict(test='two_new_artificial_entities_two_scores_ARY_equal_priority_ARQ_fresher_strict4Q',status='PASS',receipt=rr[0])]
# Later annual revision bad: latest record selected, never revive older good annual.
bad=deepcopy(rows)
for identity in ids:
 old=next(x for x in rows if x['security_id']==identity and x['dimension']=='ARY');rev=deepcopy(old);rev.update(public_date='2019-04-10',assumed_available_at='2019-04-11T21:00:00+00:00',source_ordinal=len(bad));rev['quality']['ebit']='REJECTED_QUALITY';rev['values']['ebit']='99999';bad.append(rev)
b=make('bad_revision_input',bad);out,br=calculate_batch([call],scope=scope,input_manifest=b,execution=dict(root_authorization=AUTH,artifact_root=str(F/'bad_revision'),resume=False),registry=r)
for x in out:
 if x.period_id=='201904':
  k=ids.index(x.security_id);q=Fraction(46+k*12,460+k*80)
  with localcontext()as ctx:ctx.prec=100;assert abs(x.raw_value-Decimal(q.numerator)/Decimal(q.denominator))<Decimal('1e-70')
for proof in br[0]['selection_proofs']:
 assert proof['branches']['ARY']['selected_ordinals']['2018-12-31']in [12,13];assert proof['branches']['ARY']['state']=='REJECTED_INPUT'
checks.append(dict(test='latest_bad_annual_not_older_good_annual_then_original_ARY_ARQ_merge',status='PASS',receipt=br[0]))
# Missing actual quarter leaves strict4Q gap. Original merge may use independently valid annual.
gap=[x for x in rows if not(x['dimension']=='ARQ'and x['reportperiod']=='2018-06-30')];b=make('gap_input',gap);go,gr=calculate_batch([call],scope=scope,input_manifest=b,execution=dict(root_authorization=AUTH,artifact_root=str(F/'gap'),resume=False),registry=r)
compare(go,{(identity,s['period_id']):Fraction(7,100)for identity in ids for s in scores});assert all(p['branches']['ARQ']['reason'].startswith('CACHE_STRICT_FOUR')for p in gr[0]['selection_proofs']);checks.append(dict(test='missing_quarter_no_compression_and_explicit_original_annual_merge',status='PASS'))
# Score chunks equal whole; actual exit1+resume uses the same shared atomic committer.
chunks=[]
for i,s in enumerate(scores):
 sc=deepcopy(scope);sc['signal_schedule']=[s];b=make('chunk_input'+str(i),rows,sc);o,_=calculate_batch([call],scope=sc,input_manifest=b,execution=dict(root_authorization=AUTH,artifact_root=str(F/('chunk'+str(i))),resume=False),registry=r);chunks+=o
assert sorted((x.security_id,x.period_id,x.raw_value)for x in chunks)==sorted((x.security_id,x.period_id,x.raw_value)for x in actual);checks.append(dict(test='whole_vs_chunks',status='PASS'))
request=dict(calls=[call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=False,artificial_interrupt_after_commits=1));qp=F/'interrupt_request.json';put(qp,request);command=[str(PROJECT/'.venv-qlib/bin/python'),'-B','-c',"import json,sys;from api import calculate_batch;calculate_batch(**json.load(open(sys.argv[1])))",str(qp)];p=subprocess.run(command,cwd=H,text=True,capture_output=True);(F/'interrupt_stderr.txt').write_text(p.stderr);assert p.returncode==1 and'ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT'in p.stderr
before=pin(F/'resume/part_201904.json');o,rs=calculate_batch([call],scope=scope,input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/'resume'),resume=True),registry=r);compare(o,expected);assert before==pin(F/'resume/part_201904.json')and rs[0]['commits'][0]['resumed'];checks.append(dict(test='actual_child_exit1_same_bound_resume',status='PASS',child_exit=1,receipt=rs[0]))
# Append only future-available facts, never select them at either prior score.
future=deepcopy(rows)
for identity in ids:
 rev=deepcopy(next(x for x in rows if x['security_id']==identity and x['dimension']=='ARY'));rev.update(public_date='2020-01-02',assumed_available_at='2020-01-03T21:00:00+00:00',source_ordinal=len(future));rev['values']['ebit']='999999';future.append(rev)
b=make('future_input',future);o,fr=calculate_batch([call],scope=scope,input_manifest=b,execution=dict(root_authorization=AUTH,artifact_root=str(F/'future'),resume=False),registry=r);compare(o,expected);checks.append(dict(test='future_revision_append_invariant',status='PASS'))
put(F/'result.json',dict(status='PASS_ARTIFICIAL_FINANCE_EBIT_SALE_ONLY',origin='ARTIFICIAL',checks=checks,new_real_body_reads=0,source_rows=len(rows),source_bytes=json.loads(Path(binding['path']).read_text())['payload']['bytes'],PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,limitations='Other D source formulas and signed role deltas/OSAP not automatically scoped-validated.'))
print('PASS_ARTIFICIAL_FINANCE',len(checks))

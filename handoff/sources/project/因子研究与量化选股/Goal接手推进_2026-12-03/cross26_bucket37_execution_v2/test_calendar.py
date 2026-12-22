"""Pinned calendar metadata plus synthetic terminal-row regression; no real source frames."""
from pathlib import Path
import json,ast
import supplement as s
HERE=Path(__file__).resolve().parent
plan=s.context();request=json.loads(s.checked(plan['request']).read_bytes());ref=request['input']['calendar'];calendar=json.loads(s.checked(ref).read_bytes())['calendar'];assert len(calendar)==503 and calendar[-1]['period_id']=='2011-01-03' and request['scope']['last']=='2010-12-31'
core=s.load_module(request['code']['supply'],'_terminal_fixture_supply');slot=calendar[-1]
raw=dict(native_security_id=s.NATIVE,source_namespace_id=1,published_at=None,available_at=None,origin='REAL',date=slot['period_id'],source_row_id=99,field_issue_mask=0,assumed_available_at=slot['input_ready_at'],open=2.,high=3.,low=1.,close=2.5,volume=100.)
for f in s.FIELDS:raw[f+'_purpose_quality_ready']=True
v,t,o,proof=s.populate_row([raw],calendar,core,complete_frame_proof=True);qa=s.verify_row([raw],calendar,core,v,t,o,complete_frame_proof=True);assert t.shape==(503,5) and (t[-1]==1).all() and o[-1]==99 and qa['field_checks']==2515 and len(proof['known_absence_slots'])==502
# Original prepare function stays byte-identical apart from one literal in its isolated AST.
rawsource=(s.FROZEN/'supplement.py').read_text();node=next(n for n in ast.parse(rawsource).body if isinstance(n,ast.FunctionDef) and n.name=='prepare_data');original=ast.get_source_segment(rawsource,node);assert original.count("calendar[-1]['period_id']=='2010-12-31'")==1;assert s.prepare_data.__globals__['HERE']==HERE and s.context.__globals__['HERE']==s.FROZEN
# The new function contains the actual last date and still reads to calendar[-1].
assert '2011-01-03' in s.prepare_data.__code__.co_consts and '2010-12-31' not in s.prepare_data.__code__.co_consts
assert "reader.native(NATIVE,calendar[-1]['period_id'])" in original
builder=(HERE/'build_expected.py').read_text();assert 'dict(samples=len(rows),' in builder and 'dict(samples=312,' not in builder
samples=json.loads(s.checked(plan['sample_plan']).read_bytes());assert samples['sample_count']==338
result=dict(status='CALENDAR_TERMINAL_FIXTURE_PASSED',calendar=ref,rows=503,synthetic_terminal_row=slot,field_checks=2515,samples=338,isolated_prepare_literal_edits=1,summary_only_count_fix=True,real_prepare_executed=False,production_formula_executed=False,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))

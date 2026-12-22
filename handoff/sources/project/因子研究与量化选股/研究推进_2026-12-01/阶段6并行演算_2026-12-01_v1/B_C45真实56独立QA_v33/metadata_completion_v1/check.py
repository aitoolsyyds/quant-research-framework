from pathlib import Path
import json,hashlib,os
H=Path(__file__).resolve().parent;N=H.parent.parent;P=N/'C_REAL月窗与市场56共享接入_v45';paths=[P/'plan.json',P/'effective_outputs.json',N/'D_月窗48共享上下文适配_v29/specs.json',N/'C_有限窗口135共享上下文_v39/routes135.json'];data=[];pins=[]
for p in paths:
 b=p.read_bytes();data.append(json.loads(b));pins.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()})
plan,rows,spec,finite=data;sp=spec['records'];fr={r['_sid']:r for r in finite['routes']};tests=[]
def ck(ok,name,sid):tests.append({'pass':bool(ok),'check':name,'source':sid})
econ={'JKP-EXT251:rvolhl_21d','JKP153:bidaskhl_21d','JKP153:prc','OSAP:2026.10:BidAskSpread','OSAP:2026.10:MaxRet','OSAP:2026.10:Price','OSAP:2026.10:ReturnSkew','OSAP:2026.10:VolumeTrend'}
ck(set(plan['source_ids'])==set(sp)|econ,'exact_source_set_from_D29_and_prior_economic8','all')
for r in rows:
 sid=r['source_id'];s=sp[sid]if sid in sp else fr[sid]
 ck(r['parameters']==s['parameters'],'parameters_against_external_frozen_component',sid)
 ck(r['source_version']==(s['source_version']if sid in sp else s['_source_version']),'source_revision_against_external_component',sid)
 expected=(s.get('accepted_input_project_version') or 'HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1')if sid in sp else s['project_version']
 ck(r['project_version']==expected,'effective_project_against_external_component',sid)
 ck(r['registration_scope_project_version']==plan['mapping'][sid]['selected_project_version'],'registration_project_against_plan',sid)
out={'status':'PASS'if all(x['pass']for x in tests)else'ISSUES','PID':os.getpid(),'actual_exit':0 if all(x['pass']for x in tests)else 1,'tests':tests,'pins':pins,'private_body_reads':0,'numeric_recomputations':0,'scope':'metadata complement; does not rewrite frozen17 parent files','additional_current_C45_read_bytes':sum(x['bytes']for x in pins[:2]),'prior_metadata_command_failure':'native7930d4 SyntaxError before execution/0body; corrected whitespace else1 -> else 1; failed command retained in native transcript'}
(H/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(out['status'],len(tests));print([x for x in tests if not x['pass']][:10]);print('C45bytes',out['additional_current_C45_read_bytes']);__import__('sys').exit(out['actual_exit'])

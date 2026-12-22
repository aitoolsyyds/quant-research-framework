from pathlib import Path
import sys,os,json
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
H=Path(__file__).resolve().parent;G=H.parent;P=G/'other6_CHNR_delta_preparation_v1';sys.path.insert(0,str(P));import entry as E
phase,task=sys.argv[1:];y=task.split('.')[-1];assert task=='other6.CHNR.oracle.'+y and y in {str(n)for n in range(2011,2026)};own=P/'years'/y;J=E.load(G/'other6_full_history_preparation_v1/oracle_job.py','_CHNR_original_remaining_oracle');m,c=J.bind(own)
if phase=='projection':m.materialize(m.pin(own/'PROJECTION_SCOPE.json'),own/'PROJECTION.json')
elif phase=='expected':
 f=own/'EXPECTED_SCOPE_EXECUTION_V2.json';assert not f.exists();f.write_text(json.dumps(dict(status='RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION',stage='calculation_correctness_only',efficacy_authorized=False,projection=m.pin(own/'PROJECTION.json'),samples=m.pin(own/'SAMPLES.json'),code={n:m.pin(P.parent/'other6_preparation'/n)for n in ['calculate_expected.py','oracle_adapter.py','materialize_samples.py']}),indent=2));c.calculate(m.pin(own/'PROJECTION.json'),m.pin(f),own/'EXPECTED_CANDIDATE_EXECUTION_V2.json')
else:raise AssertionError(phase)

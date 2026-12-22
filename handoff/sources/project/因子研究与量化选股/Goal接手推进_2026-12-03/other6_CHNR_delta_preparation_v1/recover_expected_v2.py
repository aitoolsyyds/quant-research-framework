from pathlib import Path
import sys,os,json
H=Path(__file__).resolve().parent
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
import entry as E
phase,task=sys.argv[1:];assert phase=='expected_v2'and task=='other6.CHNR.2010'
native=H/'native'/task;e=json.loads((native/'projection.exit.json').read_text());assert type(e['native_exit'])is int and e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'
job=E.load(E.G/'other6_full_history_preparation_v1/oracle_job.py','_CHNR_original_oracle_job_expected_v2');own=H/'years/2010';m,c=job.bind(own);O=E.G/'other6_preparation'
ref=own/'EXPECTED_SCOPE_V2.json';assert not ref.exists();ref.write_text(json.dumps(dict(status='RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION',stage='calculation_correctness_only',efficacy_authorized=False,projection=m.pin(own/'PROJECTION.json'),samples=m.pin(own/'SAMPLES.json'),code={n:m.pin(O/n)for n in ['calculate_expected.py','oracle_adapter.py','materialize_samples.py']}),indent=2));c.calculate(m.pin(own/'PROJECTION.json'),m.pin(ref),own/'EXPECTED_CANDIDATE_V2.json')

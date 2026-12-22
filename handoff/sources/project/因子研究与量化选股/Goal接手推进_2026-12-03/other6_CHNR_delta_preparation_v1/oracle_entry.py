from pathlib import Path
import sys,json
import entry as E
H=E.H;O=E.G/'other6_preparation'
def main():
 phase,y=sys.argv[1:];assert phase in ['preflight','projection','expected']and y in {str(n)for n in range(2010,2026)};own=H/'years'/y;job=E.load(E.G/'other6_full_history_preparation_v1/oracle_job.py','_CHNR_original_oracle_job');m,c=job.bind(own)
 if phase=='preflight':m.preflight();return
 if phase=='projection':m.materialize(m.pin(own/'PROJECTION_SCOPE.json'),own/'PROJECTION.json');return
 expected=dict(status='RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION',stage='calculation_correctness_only',efficacy_authorized=False,projection=m.pin(own/'PROJECTION.json'),samples=m.pin(own/'SAMPLES.json'),code={n:m.pin(O/n)for n in ['calculate_expected.py','oracle_adapter.py','materialize_samples.py']});m.save(own/'EXPECTED_SCOPE.json',expected);c.calculate(m.pin(own/'PROJECTION.json'),m.pin(own/'EXPECTED_SCOPE.json'),own/'EXPECTED_CANDIDATE.json')
if __name__=='__main__':main()

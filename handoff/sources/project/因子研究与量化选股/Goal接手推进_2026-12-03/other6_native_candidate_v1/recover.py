"""Bounded independent sample projection/oracle only, never production or acceptance."""
from pathlib import Path
import sys,json,hashlib
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_preparation'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def verify():
 for ref in json.loads((HERE/'CODE_PINS.json').read_bytes()):assert pin(Path(ref['path']))==ref,'SOURCE_DRIFT'
if __name__=='__main__':
 verify();phase=sys.argv[1];sys.path.insert(0,str(PREP));import materialize_samples as m
 if phase=='projection':
  r=m.materialize(pin(HERE/'PROJECTION_RELEASE.json'),PREP/'REAL_SAMPLE_PROJECTION_v1.json')
 elif phase=='expected':
  import calculate_expected as c
  r=c.calculate(pin(PREP/'REAL_SAMPLE_PROJECTION_v1.json'),pin(HERE/'EXPECTED_RELEASE.json'),PREP/'REAL_EXPECTATION_CANDIDATE_v1.json')
 else:raise ValueError('phase')
 print(json.dumps(r))

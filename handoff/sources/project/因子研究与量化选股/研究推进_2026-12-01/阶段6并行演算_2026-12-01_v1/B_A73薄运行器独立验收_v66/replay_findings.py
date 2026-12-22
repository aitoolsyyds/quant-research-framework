"""Replay the four omissions against exact A73 verification code, without writing."""
from pathlib import Path
from qa import A,H,get,import_frozen_thin

def main():
 m=import_frozen_thin()
 root=A/'run_B66_independent_artificial_v1'
 model=get(root/'synthetic_input'/'input.json')
 node=model['plan']['phase_keys']['H1']['microbatches'][0]
 actual=get(H/'qa_result.json')
 exemplar=get(root/'committed'/'H1_01'/'commit.json')
 for finding in actual['findings']:
  path=Path(finding['mutated_own_only'])
  assert path.is_relative_to(H/'negative_commits')
  r=m.verify_commit(path.parent,exemplar['identity'],node)
  assert r['keys']==finding['keys']
  print(f"{finding['case']}: accepted by frozen A73 verifier",flush=True)

if __name__=='__main__':main()

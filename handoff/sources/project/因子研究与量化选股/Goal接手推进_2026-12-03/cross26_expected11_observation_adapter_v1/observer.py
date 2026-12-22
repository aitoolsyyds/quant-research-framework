"""Narrow bounded reader for non-atomic original input launch/exit observation only."""
from pathlib import Path
import json,time

def allowed(path,root):
 p=Path(path).absolute();root=Path(root).absolute()
 if p.resolve()!=p or root.resolve()!=root:raise ValueError('OBSERVATION_PATH_SYMLINK_OR_ALIAS')
 try:parts=p.relative_to(root).parts
 except ValueError:raise ValueError('OBSERVATION_OUTSIDE_INPUT_NATIVE')
 if len(parts)!=5:raise ValueError('OBSERVATION_EXACT_NATIVE_PATH_REQUIRED')
 years,y,native,task,file=parts
 if years!='years' or y not in tuple(map(str,range(2013,2024))) or native!='native' or task!=f'cross26.{y}.bucket00.input' or file not in {f'{k}.{s}.json' for k in ['metadata','prepare','input_qa'] for s in ['launch','exit']}:raise ValueError('OBSERVATION_EXACT_NATIVE_PATH_REQUIRED')
 return p

def read(path,root,*,seconds=0.75):
 p=allowed(path,root)
 if not(0<seconds<=1):raise ValueError('BOUNDED_OBSERVATION_RETRY_ONLY')
 deadline=time.monotonic()+seconds
 while True:
  try:return json.loads(p.read_text())
  except (json.JSONDecodeError,FileNotFoundError):
   remaining=deadline-time.monotonic()
   if remaining<=0:raise
   time.sleep(min(0.025,remaining))

"""Scalar phase observation only. Original rows, encoder, GC and resource policy are unchanged."""
from pathlib import Path
from functools import wraps
import os,sys,json,resource,time,importlib.util

def install(runner,log):
 log=Path(log);g=Path(__file__).resolve().parent.parent
 s=importlib.util.spec_from_file_location('_original_native_rss_observer',g/'technical_27_2024_memory_candidate_v1/observe.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
 sys.path.insert(0,str(g.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import group_rss
 def note(stage,**fields):
  assert log.parent.is_dir(),'ORIGINAL_ATTEMPT_MUST_EXIST_BEFORE_OBSERVATION'
  r=dict(stage=stage,pid=os.getpid(),pgid=os.getpgrp(),current_rss=m.current_rss(),worker_group_rss=group_rss().get(os.getpgrp(),0),process_highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,monotonic=time.monotonic(),**fields)
  with log.open('a')as f:f.write(json.dumps(r,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
 original_factory=runner.calculation_engine
 @wraps(original_factory)
 def factory(*args,**kw):
  engine=original_factory(*args,**kw);original=engine.calculate
  @wraps(original)
  def calculate(native,table,sessions,refs,namespace,targets,identity):
   note('NATIVE_GENERATION_ENTER',native=native,input_rows=len(table),targets=len(targets));complete=False
   try:
    yield from original(native,table,sessions,refs,namespace,targets,identity);complete=True
   finally:note('NATIVE_GENERATION_EXIT_AFTER_ORIGINAL_GC',native=native,completed=complete)
  engine.calculate=calculate;return engine
 runner.calculation_engine=factory
 original_pack=runner.LocalCodec.pack
 @wraps(original_pack)
 def pack(self,*args,**kw):
  progress=args[-1];part=progress.get('part');note('CODEC_PACK_ENTER',part=part);complete=False
  try:
   result=original_pack(self,*args,**kw);complete=True;return result
  finally:note('CODEC_PACK_EXIT',part=part,completed=complete)
 runner.LocalCodec.pack=pack
 original_write=runner.write_table
 @wraps(original_write)
 def write(*args,**kw):
  kind,table,target=args[2:5];note('CODEC_TABLE_WRITE_ENTER',table=kind,rows=len(table),arrow_bytes=table.nbytes,target=str(target));complete=False
  try:
   result=original_write(*args,**kw);complete=True;return result
  finally:note('CODEC_TABLE_WRITE_EXIT',table=kind,completed=complete)
 runner.write_table=write
 return dict(observation='SCALAR_NATIVE_AND_CODEC_LIFECYCLE_ONLY',gc_unchanged=True,row_objects_unmodified=True)

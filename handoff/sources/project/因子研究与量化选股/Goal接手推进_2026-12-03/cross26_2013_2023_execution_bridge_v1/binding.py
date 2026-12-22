"""Fixed176 metadata plans; original2012/native segment services, new isolated controller state."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,json
H=Path(__file__).resolve().parent;G=H.parent;FROZEN=G/'cross26_2013_2023_segmented_production_queue_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
source=load(FROZEN/'bridge.py','_fixed11year_metadata_bridge');C=source.C
pin,checked,doc,need,save=source.pin,source.checked,source.doc,source.need,source.save
YEARS=source.YEARS;adoption=source.adoption;task=source.task;job=source.job;V=source.V
full_collect_plan=source.full_collect_plan

def verify():
 for r in doc(pin(H/'RELEASE.json'))['pins']:checked(r)
def queue_ref(y):need(y in YEARS,'ONLY11FROZEN_YEARS');return pin(FROZEN/'plans'/y/'QUEUE.json')
def source_binding(y):return pin(FROZEN/'sources'/y/'INPUT_SOURCE_BINDING.json')
def runner(y):
 owner=H/'years'/y
 run=FunctionType(C.run_segments.__code__,C.run_segments.__globals__|dict(H=owner,original=SimpleNamespace(job=job)),C.run_segments.__name__,C.run_segments.__defaults__,C.run_segments.__closure__)
 factory=C.supervisor_factory;sup=FunctionType(factory.__code__,factory.__globals__|dict(H=owner),factory.__name__,factory.__defaults__,factory.__closure__)(G/'fiscal_partial_recovery/supervise.py')
 return run,sup


def started(mode,years):
 import os,sys,time
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 attempt=H/'attempts'/str(time.time_ns());attempt.mkdir(parents=True)
 save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),mode=mode,years=years,release=pin(H/'RELEASE.json'),plan=pin(H/'PLAN.json'),selection=pin(H/'ROOT_SELECTION.json'),topology='ORIGINAL_SERIAL_NATIVE_PHASE_GROUP',formal_credit=0))

"""Scalar boundary recorder; no frame locals, rows, API, pool or certificate capture."""
from pathlib import Path
import importlib.util,json,os,resource,sys
SOURCE=Path(__file__).resolve().parent.parent/'technical_27_2024_memory_candidate_v1/observe.py'
spec=importlib.util.spec_from_file_location('_recursive_sink_original_rss',SOURCE);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
def scalar_observer(path):
    path=Path(path);sequence=0
    def observe(stage,source_id,day,count):
        nonlocal sequence
        if not(type(stage)is str and(source_id is None or type(source_id)is str)and(day is None or type(day)is str)and type(count)is int):raise ValueError('SCALAR_OBSERVATION_ONLY')
        sequence+=1
        record=dict(sequence=sequence,stage=stage,source_id=source_id,day=day,count=count,pid=os.getpid(),current_process_rss=module.current_rss(),peak_process_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,ru_maxrss_unit='bytes'if sys.platform=='darwin'else'KiB',objects_serialized_for_measurement=False)
        with path.open('a')as f:f.write(json.dumps(record,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
    return observe

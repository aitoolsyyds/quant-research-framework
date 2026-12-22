"""Frozen tail+stream daily class, scalar-only observations; no publisher or kernel change."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
from contextlib import contextmanager
import importlib.util,sys,weakref,json,os,subprocess
H=Path(__file__).resolve().parent;G=H.parent;D=G/'technical_daily_compact_assembly_candidate_v4'

def load(path,name):
    s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def binding(original_binding,monitor):
    tail=load(G/'technical_daily_tail_delete_fix_v1/patch.py','_execution_v3_frozen_tail')
    stream=load(G/'technical_stream_encode_candidate_v2/stream_encode.py','_execution_v3_frozen_stream')
    original_consume=stream.consume_encode
    class Codec:
        def __init__(self,c):self.original=c
        def __getattr__(self,name):return getattr(self.original,name)
        def encode(self,rows,window):
            monitor.event('stream_encode_enter')
            result=self.original.encode(rows,window)
            monitor.event('stream_encode_return',dict(encoded_arrow_bytes=sum(t.nbytes for t in result[0].values())))
            return result
    def consume(c,rows,window,ref,expected,observe=lambda *args:None):
        def observe_clear(stage,values):
            monitor.event(stage,dict(rows=values));observe(stage,values)
        return original_consume(Codec(c),rows,window,ref,expected,observe=observe_clear)
    # Private daily_class function globals; frozen stream module unchanged.
    factory=FunctionType(stream.daily_class.__code__,dict(stream.daily_class.__globals__,consume_encode=consume),stream.daily_class.__name__,stream.daily_class.__defaults__,stream.daily_class.__closure__)
    StreamDays=factory(original_binding.CompactDays)
    class Pack:
        def __init__(self,book):self.original=book
        def __getattr__(self,name):return getattr(self.original,name)
        def pack(self,tables):
            monitor.event('original_pack_enter',dict(book=self.original,input_arrow_bytes=sum(t.nbytes for t in tables.values())))
            result=self.original.pack(tables)
            monitor.event('original_pack_return',dict(book=self.original,compact_arrow_bytes=sum(t.nbytes for t in result.values())))
            return result
    class Days(StreamDays):
        def add(self,rows):
            original=self.book;self.book=Pack(original)
            try:return super().add(rows)
            finally:self.book=original
    readers=[];OriginalReader=original_binding.Reader
    def capture(compact):
        reader=OriginalReader(compact);readers.append(reader);return reader
    daily_bind=tail.bind(original_binding.daily_bind)
    original=original_binding.bind_with_monitor
    base=FunctionType(original.__code__,dict(original.__globals__,daily_bind=daily_bind,CompactDays=Days,Reader=capture),original.__name__,original.__defaults__,original.__closure__)
    def bind_with_monitor(original_run,actual_monitor):
        if actual_monitor is not monitor:raise ValueError('ONE_SCALAR_MONITOR')
        result=base(original_run,actual_monitor)
        candidate=result.__globals__['MATCH'].candidate
        @contextmanager
        def reuse(*args,**kwargs):
            with candidate.using_reuse(*args,**kwargs)as pool:
                monitor.pool_ref=weakref.ref(pool)
                try:yield pool
                finally:monitor.pool_ref=None
        result.__globals__['MATCH']=SimpleNamespace(**(vars(result.__globals__['MATCH'])|dict(candidate=SimpleNamespace(**(vars(candidate)|dict(using_reuse=reuse))))))
        return result
    first=original_binding.firstblock_callable
    private_first=FunctionType(first.__code__,dict(first.__globals__,bind_with_monitor=bind_with_monitor),first.__name__,first.__defaults__,first.__closure__)
    private_first._private_bind_with_monitor=bind_with_monitor
    private_first._stream_class=Days
    return private_first,readers


def monitor_class(original):
    class Monitor(original):
        pool_ref=None
        def event(self,stage,values=None):
            super().event(stage,values)
            values=values or {};pool=self.pool_ref()if self.pool_ref is not None else None
            stats=dict(trajectories=0,encoded_input_bytes=0,result_list_items={})
            if pool is not None:
                stats['trajectories']=len(pool.trajectories)
                for encoded,result in pool.trajectories.values():
                    stats['encoded_input_bytes']+=len(encoded)
                    if isinstance(result,dict):
                        for key in ['outputs','states','certificates','first_branches']:
                            value=result.get(key)
                            if isinstance(value,(list,tuple)):stats['result_list_items'][key]=stats['result_list_items'].get(key,0)+len(value)
            group=os.getpgrp();members=[]
            output=subprocess.check_output(['/bin/ps','-axo','pid=,pgid=,rss=,state='],text=True,timeout=5)
            for line in output.splitlines():
                fields=line.split()
                if len(fields)==4 and int(fields[1])==group and not fields[3].startswith('Z'):
                    members.append(dict(pid=int(fields[0]),rss_bytes=int(fields[2])*1024,state=fields[3]))
            record=dict(stage=stage,pid=os.getpid(),pgid=group,current_pgid_members=members,current_group_rss=sum(m['rss_bytes']for m in members),pool_containers=stats,arrow_bytes={k:v for k,v in values.items()if k.endswith('_arrow_bytes')and type(v)is int},objects_serialized_for_measurement=False)
            with self.path.with_name('SCALAR_OWNERSHIP.jsonl').open('a')as f:f.write(json.dumps(record,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
    return Monitor

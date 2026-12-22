"""Isolated observations around unchanged annual code; does not run on import."""
import ast,copy,ctypes,gc,json,os,resource,sys,weakref
from pathlib import Path
from types import MethodType

def current_rss():
    # Darwin SDK sys/proc_info.h: PROC_PIDTASKINFO=4, six uint64 then twelve int32.
    if sys.platform!='darwin':return None
    lib=ctypes.CDLL('/usr/lib/libproc.dylib',use_errno=True)
    call=lib.proc_pidinfo;call.argtypes=[ctypes.c_int,ctypes.c_int,ctypes.c_uint64,ctypes.c_void_p,ctypes.c_int];call.restype=ctypes.c_int
    buffer=ctypes.create_string_buffer(96)
    if call(os.getpid(),4,0,buffer,96)!=96:raise OSError(ctypes.get_errno(),'proc_pidinfo taskinfo')
    return int.from_bytes(buffer.raw[8:16],sys.byteorder)

class Monitor:
    def __init__(self,path,*,collect=False):
        self.path=Path(path);self.collect=collect;self.refs=[];self.sequence=0
    def event(self,stage,values=None):
        # Never retain frame locals or value objects. Only scalar lengths survive.
        values={} if values is None else values
        sizes={k:len(values[k]) for k in ('rows','obs','opening','cal','slots','visible','opens_') if k in values and hasattr(values[k],'__len__')}
        book=values.get('book');pool=values.get('pool')
        if book is not None:
            sizes['book_items']=len(book.items);sizes['book_pending']=len(book.pending)
            sizes['book_wire_bytes']=sum(len(item[1]) for item in book.items.values())
        if pool is not None:sizes['reuse_trajectories']=len(pool.trajectories)
        rss_before_gc=current_rss()
        collected=gc.collect() if self.collect and stage in ('coordinate_prepared_released','finite_returned','recursive_returned','rows_released','tables_released') else None
        self.refs=[(name,ref) for name,ref in self.refs if ref() is not None]
        self.sequence+=1
        record=dict(current_process_rss=current_rss(),rss_before_gc=rss_before_gc,sequence=self.sequence,stage=stage,pid=os.getpid(),peak_process_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,ru_maxrss_unit='bytes' if sys.platform=='darwin' else 'KiB',sizes=sizes,tracked_prepared_or_context_alive=len(self.refs),gc_collected=collected)
        with self.path.open('a') as stream:stream.write(json.dumps(record,sort_keys=True)+'\n');stream.flush();os.fsync(stream.fileno())
    def api(self,api):
        original=api.prepare;monitor=self
        def prepare(instance,*args,**kwargs):
            monitor.event('prepare_enter')
            result=original(*args,**kwargs)
            monitor.refs.extend([('prepared',weakref.ref(result)),('context',weakref.ref(result.context))])
            monitor.event('prepare_return')
            return result
        api.prepare=MethodType(prepare,api)

# Exact statement strings gate source drift; formula statements are never changed.
SITES={
 'core, plan, api, bridge, checkpoint, sources = rt':('api_bound','after'),
 'del p':('coordinate_prepared_released','after'),
 'book = Book(codec)':('coordinate_ready_before_blocks','after'),
 'rows = []':('block_rows_begin','after'),
 'rows.extend(batch.NativePrefix(rt, native, slots, visible, opens_, provenance).rows(appointments, [day], finite))':('finite_returned','after'),
 'rows.extend(recalc(api, view, slots, visible, opens_, provenance, [apps[day]], recursive, stc_profile=PRODUCER.STC_PROFILE))':('recursive_returned','after'),
 'tables, hash_expected = codec.encode(rows, win)':('encoded','after'),
 'del rows':('rows_released','after'),
 'compact = book.pack(tables)':('book_packed','after'),
 'del compact, tables, t':('tables_released','after'),
}
def bind(original_run,monitor):
    import inspect
    tree=ast.parse(inspect.getsource(original_run));fn=copy.deepcopy(tree.body[0]);counts={key:0 for key in SITES}
    class Observe(ast.NodeTransformer):
        def visit(self,node):
            node=super().visit(node)
            if isinstance(node,ast.stmt):
                key=ast.unparse(node)
                if key in SITES:
                    counts[key]+=1;stage,_=SITES[key]
                    tail=ast.parse("MONITOR.event("+repr(stage)+", locals())").body
                    if stage=='api_bound':tail.insert(0,ast.parse('MONITOR.api(api)').body[0])
                    return [node,*tail]
            return node
    fn=Observe().visit(fn)
    if any(n!=1 for n in counts.values()):raise ValueError('EXACT_OBSERVATION_SITES:'+repr(counts))
    class Strip(ast.NodeTransformer):
        def visit_Expr(self,node):
            call=node.value
            if isinstance(call,ast.Call) and isinstance(call.func,ast.Attribute) and isinstance(call.func.value,ast.Name) and call.func.value.id=='MONITOR':return None
            return node
    restored=Strip().visit(copy.deepcopy(fn))
    if ast.dump(restored,include_attributes=False)!=ast.dump(tree.body[0],include_attributes=False):raise ValueError('ORIGINAL_AST_CHANGED_BEYOND_OBSERVATION')
    ast.fix_missing_locations(fn)
    ns=dict(original_run.__globals__,MONITOR=monitor)
    exec(compile(ast.Module(body=[fn],type_ignores=[]),original_run.__code__.co_filename+':memory_observation_only','exec'),ns)
    return ns[original_run.__name__],counts


def firstblock_compute(adapter,new_owner,monitor):
    """Return a private compute(native) callable; do not execute or seed files here.

    Caller must first bind and verify the exact old request and immutable owned
    source-frame/coordinate files in an isolated new_owner/runs/109467 tree.
    Original formulas, block geometry and budgets are retained. Only stop after
    the first newly committed original block, never partial rows or a fake READY.
    """
    from types import FunctionType,SimpleNamespace
    new_owner=Path(new_owner)
    if not new_owner.is_absolute() or new_owner.resolve()==Path(adapter.HERE).resolve():raise ValueError('ISOLATED_OWNER_REQUIRED')
    original_basis=adapter.basis
    def basis(native):
        if native!=109467:raise ValueError('ONE_FAILURE_NATIVE_ONLY')
        annual,entry,book,*rest=original_basis(native)
        run,_=bind(annual.run,monitor);run.__globals__['Book']=book
        def first(*args,**kwargs):
            kwargs['stop_after']=1
            return run(*args,**kwargs)
        private=SimpleNamespace(**vars(annual));private.run=first
        return (private,entry,book,*rest)
    old=adapter.compute
    result=FunctionType(old.__code__,dict(old.__globals__,basis=basis,HERE=new_owner),old.__name__,old.__defaults__,old.__closure__)
    result.__kwdefaults__=old.__kwdefaults__
    return result

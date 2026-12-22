"""Original compact read contract with complete logical128MiB admission, one fact decode."""
from hashlib import sha256
from pathlib import Path
import ast,copy,inspect

LIMIT=128<<20

def original_loader(compact):
    node=next(n for n in ast.parse(inspect.getsource(compact.read_committed)).body if isinstance(n,ast.FunctionDef))
    cut=next(i for i,n in enumerate(node.body) if isinstance(n,ast.If) and ast.unparse(n.test)=='absorb')
    # Reuse exact original path/stat/pin/encoded cap/footer cap/read/close statements.
    node.body=node.body[:cut]+[ast.Return(ast.Tuple(elts=[ast.Name('tables',ast.Load()),ast.Name('declared',ast.Load())],ctx=ast.Load()))]
    ast.fix_missing_locations(node);ns=dict(vars(compact));exec(compile(ast.Module(body=[node],type_ignores=[]),str(compact.__file__)+':original_load_prefix_only','exec'),ns)
    return ns['read_committed']

class Reader:
    def __init__(self,compact):self.compact=compact;self.load=original_loader(compact);self.events=[]
    def _expand(self,c,book,tables,evidence=None,path=None):
        # Only original Book.expand/restore reconstructs certificate/path semantics.
        small={k:tables[k].slice(0,0) for k in ('facts','clock','contract','envelope')}
        small.update(evidence_refs=tables['evidence_refs'].slice(0,0) if evidence is None else tables['evidence_refs'].slice(evidence,1),path_refs=tables['path_refs'].slice(0,0) if path is None else tables['path_refs'].slice(path,1),shared=tables['shared'].slice(0,0))
        return book.expand(small)
    def logical_admission(self,c,tables,book,window):
        schemas=c.SCHEMAS|dict(evidence_refs=self.compact.REFS,path_refs=self.compact.REFS,shared=self.compact.ASSETS)
        c.need(set(tables)=={'facts','clock','contract','envelope','evidence_refs','path_refs','shared'},'COMPACT_EXACT_MEMBER_SET')
        for k,t in tables.items():c.need(t.schema.equals(schemas[k]),'INEXACT_SCHEMA '+k)
        base=window.arrow_bytes+sum(tables[k].nbytes for k in ('facts','clock','contract','envelope'))
        evidence_bytes=path_bytes=0
        for i in range(tables['evidence_refs'].num_rows):
            one=self._expand(c,book,tables,evidence=i)
            # Original pack always produces nonnull binary evidence. Thus row-summed
            # nbytes exactly equals full original pack:4*n + payloadbytes, no bitmap.
            t=one['evidence'];c.need(t.num_rows==1 and t['wire'].null_count==0,'NONNULL_EXPANDED_EVIDENCE_SCHEMA');evidence_bytes+=t.nbytes;del one,t
        for i in range(tables['path_refs'].num_rows):
            one=self._expand(c,book,tables,path=i);t=one['paths']
            c.need(t.num_rows==1 and all(t[k].null_count==0 for k in ['starts','lengths']),'NONNULL_EXPANDED_PATH_SCHEMA')
            # Original pack emits nonnull lists/nonnullable uint32 elements; nbytes
            # adds exact list offsets and values without chunk/bitmap overcount.
            c.need(all(t[k].combine_chunks().values.null_count==0 for k in ['starts','lengths']),'NONNULL_EXPANDED_PATH_ELEMENTS')
            path_bytes+=t.nbytes;del one,t
        logical=base+evidence_bytes+path_bytes
        c.need(logical<=LIMIT,'COMPACT_EXPANDED_ARROW_CAP')
        return dict(full_expanded_arrow_bytes=logical,window_bytes=window.arrow_bytes,base_bytes=base-window.arrow_bytes,evidence_bytes=evidence_bytes,path_bytes=path_bytes,total_limit=LIMIT,whole_block_admission=True)
    def __call__(self,c,commit,folder,book,window,*,absorb,visit=None):
        tables,declared=self.load(c,commit,folder,book,window,absorb=absorb,visit=visit)
        if absorb:
            book.import_assets([])  # Preserve pending-state rejection even for zero shared rows.
            for batch in tables['shared'].to_batches(max_chunksize=16):book.import_assets(batch.to_pylist())
        admission=self.logical_admission(c,tables,book,window);admission['declared_compact_plus_window']=declared;self.events.append(admission)
        keys=set();states={};count=0;canonical=sha256()
        support={'contract':'contract','clock':'clock','evidence':'evidence_refs','envelope':'envelope','path':'path_refs'}
        for batch in tables['facts'].to_batches(max_chunksize=32):
            for fact in batch.to_pylist():
                selected={};record=fact.copy()
                for name,table in support.items():
                    index=fact[name]
                    if name=='path' and index is None:selected[name]=None;continue
                    c.need(type(index)is int and 0<=index<tables[table].num_rows,'INDEX_OUT_OF_BOUNDS')
                    selected[name]=index;record[name]=0
                small=self._expand(c,book,tables,evidence=selected['evidence'],path=selected['path'])
                small['facts']=c.pack('facts',[record])
                for name in ['contract','clock','envelope']:small[name]=tables[name].slice(selected[name],1)
                # Original decode enforces rawbits/type/NULL/dependency order/envelope.
                for row in c.decode(small,window):
                    key=tuple(row[x] for x in c.KEY);c.need(key not in keys,'COMPACT_DUPLICATE_KEY');keys.add(key)
                    states[row['status']]=states.get(row['status'],0)+1;canonical.update(c.fiscal.line(row))
                    if visit is not None:visit(row)
                    count+=1
                del small
        c.need(count==commit['keys'] and canonical.hexdigest()==commit['canonical'] and states==commit['states'],'COMPACT_FULL_WIRE_OR_COUNT_DRIFT')
        return keys,states


def private_function(function,reader):
    """Private publish/resume/independent-check namespace, no module-global changes."""
    from types import FunctionType
    if function.__globals__.get('read_committed') is None:raise ValueError('ORIGINAL_READER_BINDING_REQUIRED')
    clone=FunctionType(function.__code__,dict(function.__globals__,read_committed=reader),function.__name__,function.__defaults__,function.__closure__);clone.__kwdefaults__=function.__kwdefaults__;return clone

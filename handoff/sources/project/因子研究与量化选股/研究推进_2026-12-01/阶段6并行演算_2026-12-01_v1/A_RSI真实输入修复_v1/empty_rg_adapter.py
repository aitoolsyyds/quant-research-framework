"""Local repair only: exact-empty selection performs stat validation, no body open."""
from pathlib import Path

def repaired_adapter(base):
 class EmptySafeAdapter(base):
  def _read(self,part,groups,columns,batch_size):
   if not isinstance(groups,(list,tuple)):raise ValueError('explicit row-group sequence required')
   if len(groups)==0:
    p=Path(part['path']);st=p.stat()
    if(st.st_size,st.st_mtime_ns)!=(part['bytes'],part['mtime_ns']):raise ValueError('typed source stat changed even for empty selection')
    if not hasattr(self,'empty_group_skips'):self.empty_group_skips=[]
    self.empty_group_skips.append({'path':str(p),'row_groups':[],'body_opens':0,'stat_checked':True})
    print('EMPTY_RG_SKIP '+str(p.name)+' body_opens=0 stat_checked=1',flush=True)
    return
   yield from super()._read(part,groups,columns,batch_size)
 return EmptySafeAdapter

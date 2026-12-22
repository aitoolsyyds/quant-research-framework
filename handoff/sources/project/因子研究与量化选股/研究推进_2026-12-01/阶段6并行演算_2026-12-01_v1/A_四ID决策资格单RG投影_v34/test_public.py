import io,struct,json
from project import Guarded,footer,proof,H
import pyarrow as pa,pyarrow.parquet as pq
checks=[]
def reject(n,fn):
 try:fn()
 except (ValueError,AssertionError):checks.append(n);return
 raise AssertionError(n)
x=io.BytesIO(b'PAR1'+b'0'*30+struct.pack('<I',2000000)+b'PAR1');r=Guarded(x,len(x.getvalue()),1024,100);reject('oversizefooter stops after12bytes',lambda:footer(r));assert r.counts['FOOTER']==12
r=Guarded(io.BytesIO(b'0123456789'),10,4,4);reject('cap before actual source read',lambda:r.read(5));assert r.tell()==0
r.phase='BODY';r.ranges=[(2,4)];reject('range before read',lambda:r.read(1));r.seek(2);assert r.read(2)==b'23';checks.append('authorized range exact')
sink=pa.BufferOutputStream();pq.write_table(pa.table({'period_id':['202012']*4,'security_id':['A','B','C','D'],'eligible':[True]*4}),sink);raw=sink.getvalue().to_pybytes();r=Guarded(io.BytesIO(raw),len(raw),1048576,1048576);md,_=footer(r);p=proof(md,0,['period_id','security_id'],'202012',4,10000);assert p['rows']==4;checks.append('fixture valid footer/period/columns')
reject('wrongperiod blocked',lambda:proof(md,0,['period_id'],'202011',4,10000));reject('wrongrows blocked',lambda:proof(md,0,['period_id'],'202012',5,10000));reject('missingcolumn blocked',lambda:proof(md,0,['absent'],'202012',4,10000));reject('compressedbytes blocked',lambda:proof(md,0,['period_id'],'202012',4,0))
(H/'public_tests.json').write_text(json.dumps(dict(status='PASS',checks=checks,real_source_opens=0),indent=2)+'\n');print('PASS',len(checks),'public guards')

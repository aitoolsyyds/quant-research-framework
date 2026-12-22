"""Bounds/DAG equivalence, malformed input rejection, and bounded retained-node memory."""
import gzip,json,tracemalloc
from stream_trace import stream_bytes

def node(index,parent=(),groups=None,unused=None):
 value=dict(index=index,qualification_source=dict(locator='fixture',eligible=3,excluded=1,unknown=0,own_asof='2000-01-01T00:00:00+00:00'),qualified_reference_n=3,held_reasons=[],latest_required_clock=None,direct_dependencies=dict(leaf_ranges=groups or {'close':[['SHARADAR:1',[[1,4],[8,9]]],['SHARADAR:2',[[2,5]]]]},parent_node_ids=list(parent)),local_trace_sha256='a'*64)
 if unused is not None:value['unused_large_field']=unused
 return value

def ranges(root):
 result={}
 for f,groups in root['leaf_ranges'].items():
  spans=[q for _,inner in groups for q in inner]
  assert spans and all(a<=b for a,b in spans)
  result[f]=(min(a for a,_ in spans),max(b for _,b in spans))
 return result

def dag_bounds(nodes,name):
 result=ranges(nodes[name]['direct_dependencies'])
 for child in nodes[name]['direct_dependencies']['parent_node_ids']:
  for f,(a,b) in dag_bounds(nodes,child).items():
   m,n=result.get(f,(a,b));result[f]=(min(m,a),max(n,b))
 return result

def reject(raw):
 try:stream_bytes(raw,chunk=13)
 except (ValueError,EOFError,OSError,UnicodeError,TypeError):return
 raise AssertionError('invalid stream accepted')

def main():
 whole={'nodeα':node(9), 'nodeβ':node(12,['nodeα'],{'high':[['SHARADAR:3',[[0,2],[7,12]]]]})}
 raw=json.dumps(whole,ensure_ascii=False).encode();compressed=gzip.compress(raw,mtime=0)
 projected=stream_bytes(compressed,chunk=17)
 assert projected.keys()==whole.keys()
 for key in whole:
  assert ranges(projected[key]['direct_dependencies'])==ranges(whole[key]['direct_dependencies'])
  assert dag_bounds(projected,key)==dag_bounds(whole,key)
  for field in ['index','qualification_source','qualified_reference_n','held_reasons','latest_required_clock','local_trace_sha256']:assert projected[key][field]==whole[key][field]
 bad={'n':node(9,groups={'close':[['x',[[8,2]]]]})};reject(gzip.compress(json.dumps(bad).encode()))
 reject(gzip.compress(b'{"a":'+json.dumps(node(1)).encode()+b',"a":'+json.dumps(node(2)).encode()+b'}'))
 reject(gzip.compress(b'{"a":'+json.dumps(node(1)).encode()+b',}'))
 reject(gzip.compress(raw[:-2]));reject(gzip.compress(raw+b' trailing'))
 reject(compressed[:-4]);corrupt=bytearray(compressed);corrupt[-8]^=1;reject(bytes(corrupt))
 reject(gzip.compress(b'{"a":{"index":1,"index":2}}'))
 # 64 unrelated large strings must not remain in the compact mapping.
 big=json.dumps({str(i):node(i,unused=chr(65+i%26)*(128*1024)) for i in range(64)}).encode();packed=gzip.compress(big,mtime=0);del big
 tracemalloc.start();compact=stream_bytes(packed);current,peak=tracemalloc.get_traced_memory();tracemalloc.stop()
 assert all('unused_large_field' not in n for n in compact.values()) and current<1024*1024 and peak<4*1024*1024,(current,peak)
 print(json.dumps(dict(bounds_and_recursive_dag_equivalent=True,all_required_fields_and_node_ids_retained=True,bad_span_rejected=True,duplicate_node_and_nested_keys_rejected=True,truncated_json_and_gzip_rejected=True,trailing_garbage_and_crc_rejected=True,large_unused_fields_not_retained=True,retained_traced_bytes=current,peak_traced_bytes=peak,real_formula_run=False,real_full_check=False)))
if __name__=='__main__':main()

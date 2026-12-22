"""Supply two validated carriers to the frozen real-packet assembly."""
from pathlib import Path
import json
import mixed_reader as mixed
from annual_binding import function,replace
HERE=Path(__file__).resolve().parent

def install(runner,node):
 original=runner.observe_io
 ready=json.loads((HERE/'PREPARED_OVERLAY_READY_v2.json').read_bytes());audit=json.loads((HERE/'CANDIDATE_INPUT_READBACK.json').read_bytes())
 extra=[HERE/'PREPARED_OVERLAY_READY_v2.json',HERE/'CANDIDATE_INPUT_READBACK.json',Path(audit['conversion']['path'])]
 def observe(rx,root,real,prepared_paths):
  assert real is True
  rx.register({Path(r['path']):r for r in node['task']['inputs']+node['code_pins']},role='control')
  rx.register({p:mixed.pin(p) for p in extra},role='control')
  for part in ready['parts']:
   if part['native']%64==int(node['task']['id'].split('.')[1]):prepared_paths.add(Path(part['facts']['path']))
  return original(rx,root,real,prepared_paths)
 runner.observe_io=observe
 raw=Path(runner.__file__).read_text();source=function(raw,'real_packet')
 source=replace(source,{
  "complete,index,owned_root,storage=prepared_metadata(\n        rx,binding,scope,p.SCHEMA,schema,prepared_paths,unavailable)\n    cache=PreparedCache(rx,c,p,storage,complete,index,owned_root)":"cache,index,complete,mixed_ref=MIXED_OPEN_CACHE(THIS_RUNNER,rx,c,p,schema,binding,scope,prepared_paths)",
  'unavailable_ordinary_overlay_ids=unavailable)':'unavailable_ordinary_overlay_ids=unavailable,mixed_input=mixed_ref,mixed_reader=MIXED_READER_PIN)',
 })
 namespace=vars(runner)|dict(MIXED_OPEN_CACHE=mixed.open_cache,THIS_RUNNER=runner,MIXED_READER_PIN=mixed.pin(HERE/'mixed_reader.py'))
 exec(compile(source,str(runner.__file__)+':exact_mixed_packet_only','exec'),namespace);runner.real_packet=namespace['real_packet']

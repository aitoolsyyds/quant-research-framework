"""Exact supplemental scope and atomic verified buffer, before parsing."""
from pathlib import Path
import json,hashlib,os
from guard import read_pin,preflight
H=Path(__file__).resolve().parent
STATUS='CONTROLLER_AUTHORIZE_ONE_SUPPLEMENTAL_SAME_FROZEN_STC_TRACE_READ_WITH_COMMITTED_BUFFER_RECOVERY'
def atomic_json(path,obj):atomic_bytes(path,(json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode())
def atomic_bytes(path,raw):
 tmp=path.with_name(path.name+'.tmp')
 with tmp.open('xb')as f:f.write(raw);f.flush();os.fsync(f.fileno())
 os.replace(tmp,path)
 fd=os.open(str(path.parent),os.O_RDONLY)
 try:os.fsync(fd)
 finally:os.close(fd)
def supplemental_preflight():
 c,a,r,g=preflight();extra=json.loads(read_pin(c['addendum']))
 if extra['status']!=STATUS or extra['base_authority']!=c['authority']or extra['same_payload']!=a['payloads'][0]:raise ValueError('SUPPLEMENTAL_EXACT_SCOPE_REJECT')
 for k in ['failure_handoff','supplemental_request','public_parser','source_serialization']:read_pin(extra[k])
 s=read_pin(extra['source_serialization']).decode().splitlines()
 if s[extra['source_serialization']['line']-1]!=extra['source_serialization']['definition']:raise ValueError('SOURCE_TOKEN_FORMAT_REJECT')
 perm=extra['new_permission']
 if perm['additional_original_source_trace_opens_max']!=1 or perm['additional_original_trace_bytes']!=589158 or perm['source_trace_total_two_attempts']!=1178316 or perm['cumulative_source_plus_committed_buffer_read_cap']!=2097152:raise ValueError('SUPPLEMENTAL_BUDGET_REJECT')
 a['budgets']['output_bytes_cap']=perm['output_bytes_cap'];g['supplemental_authority']=c['addendum'];g['serialization_public_parser']=extra['public_parser'];g['public_source_format']=extra['source_serialization'];return c,a,r,g,extra

def stamp(p):
 s=p.stat();return dict(dev=s.st_dev,inode=s.st_ino,bytes=s.st_size,mtime_ns=s.st_mtime_ns)
def acquire(ref,extra,resume=False):
 ledger=H/'recovery_state.json';copy=H/'accepted_verified_buffer.bin';cap=extra['new_permission']['cumulative_source_plus_committed_buffer_read_cap']
 if ledger.exists():
  state=json.loads(ledger.read_text())
  if not resume or not state.get('verified_copy_committed'):raise ValueError('NO_SOURCE_REOPEN_RECOVERY_REQUIRES_COMMITTED_COPY')
  if state['cumulative_source_plus_copy_reads']+ref['bytes']>cap:raise ValueError('CUMULATIVE_READ_CAP_BEFORE_COPY_OPEN')
  state['cumulative_source_plus_copy_reads']+=ref['bytes'];state['owned_copy_reads']+=1;atomic_json(ledger,state)
  raw=copy.read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];return raw,state['original_before'],state['original_after'],state
 if resume:raise ValueError('NO_COMMITTED_RECOVERY')
 path=Path(ref['path']);before=stamp(path);assert before['bytes']==ref['bytes'];state=dict(prior_original_reads=1,prior_original_bytes=589158,new_original_open_permission_consumed=True,new_original_reads=0,new_original_bytes=0,owned_copy_reads=0,cumulative_source_plus_copy_reads=589158,verified_copy_committed=False)
 atomic_json(ledger,state) # Consume permission beforeopen: failedattempt never blindly retries source.
 with path.open('rb')as f:raw=f.read(ref['bytes']+1)
 state.update(new_original_reads=1,new_original_bytes=len(raw),cumulative_source_plus_copy_reads=589158+len(raw));atomic_json(ledger,state)
 assert state['cumulative_source_plus_copy_reads']<=cap and len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
 after=stamp(path);assert before==after
 atomic_bytes(copy,raw)
 # NoJSON/tokenparse has happened; ownedcopy iscommitted withknown verifiedbytes.
 state.update(verified_copy_committed=True,copy=dict(path=str(copy),bytes=len(raw),sha256=ref['sha256']),original_before=before,original_after=after);atomic_json(ledger,state)
 return raw,before,after,state

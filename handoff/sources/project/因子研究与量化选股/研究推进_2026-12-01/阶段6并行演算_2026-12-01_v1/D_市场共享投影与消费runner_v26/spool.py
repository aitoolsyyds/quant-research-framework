"""Once-only source-RG transaction. Incomplete intent never silently rereads."""
from pathlib import Path
import hashlib,json,os,shutil

def pin(p):
    p=Path(p);return {'name':p.name,'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def atomic_json(path,value):
    p=Path(path);tmp=p.with_suffix(p.suffix+'.tmp')
    with tmp.open('w') as f: json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(tmp,p)
    fd=os.open(p.parent,os.O_RDONLY);os.fsync(fd);os.close(fd)
class UncertainRead(RuntimeError): pass
class Spool:
    def __init__(self,root): self.root=Path(root);self.root.mkdir(parents=True,exist_ok=True)
    def paths(self,key):
        if not key or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789_-' for c in key): raise ValueError('UNSAFE_TRANSACTION_KEY')
        return self.root/(key+'.intent.json'),self.root/(key+'.staged'),self.root/key
    def verify(self,folder,source):
        r=json.loads((folder/'receipt.json').read_text())
        if r['source']!=source: raise ValueError('SOURCE_BINDING_DRIFT')
        for x in r['files']:
            if Path(x['name']).name!=x['name'] or pin(folder/x['name'])!=x: raise ValueError('COMMITTED_SPOOL_DRIFT')
        if {p.name for p in folder.iterdir()}!={x['name'] for x in r['files']}|{'receipt.json'}: raise ValueError('EXTRA_COMMITTED_FILE')
        return r
    def existing(self,key,source):
        intent,stage,final=self.paths(key)
        if final.exists(): return self.verify(final,source)
        if intent.exists():
            if stage.exists() and (stage/'receipt.json').exists():
                self.verify(stage,source);os.replace(stage,final);return self.verify(final,source)
            raise UncertainRead('HOLD_UNCERTAIN_SOURCE_READ:'+key)
        return None
    def begin(self,key,source):
        intent,stage,final=self.paths(key)
        if self.existing(key,source) is not None: raise ValueError('ALREADY_COMMITTED')
        # exclusive intent is durable before opening source. Single writer only.
        with intent.open('x') as f:json.dump(source,f);f.flush();os.fsync(f.fileno())
        fd=os.open(self.root,os.O_RDONLY);os.fsync(fd);os.close(fd)
        stage.mkdir();return stage
    def commit(self,key,source,details):
        intent,stage,final=self.paths(key)
        files=[]
        for f in sorted(stage.iterdir()):
            if not f.is_file() or f.name=='receipt.json': raise ValueError('INVALID_STAGED_FILE')
            with f.open('rb') as h:os.fsync(h.fileno())
            files.append(pin(f))
        receipt={'source':source,'files':files,'details':details}
        atomic_json(stage/'receipt.json',receipt)
        os.replace(stage,final)
        fd=os.open(self.root,os.O_RDONLY);os.fsync(fd);os.close(fd)
        return receipt

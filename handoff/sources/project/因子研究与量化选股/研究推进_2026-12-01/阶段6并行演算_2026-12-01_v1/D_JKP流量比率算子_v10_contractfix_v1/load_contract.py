"""One proposed effective metadata entry, preserving the frozen original contract."""
import hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
def checked(pin):
    b=Path(pin['path']).read_bytes()
    if len(b)!=pin['bytes']or hashlib.sha256(b).hexdigest()!=pin['sha256']:raise ValueError('contractbindingmismatch:'+pin['path'])
    return json.loads(b)
def load_contract():
    active=json.loads((P/'active_contract.json').read_text());original=checked(active['original_contract']);fix=checked(active['correction']);effective=checked(active['effective_contract'])
    assert fix['original_contract']==active['original_contract']
    assert effective['zero_rules']==fix['corrected_zero_rules']
    assert {k:v for k,v in effective.items()if k!='zero_rules'}=={k:v for k,v in original.items()if k!='zero_rules'}
    assert len(effective['sources'])==len(effective['zero_rules']['per_source'])==14
    for source,rule in zip(effective['sources'],effective['zero_rules']['per_source']):assert rule['source_id']==source['source_id']and rule['expression']==source['expression']
    return effective
if __name__=='__main__':print(json.dumps({'status':'PASS_METADATA_ONLY_14_RULES','sources':len(load_contract()['sources'])}))

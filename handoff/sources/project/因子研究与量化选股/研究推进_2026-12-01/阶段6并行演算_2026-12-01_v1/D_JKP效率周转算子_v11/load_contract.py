import hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
def load_contract():
 e=json.loads((P/'contract_metadata_errata.json').read_text());values=[]
 for key in ['original_contract','effective_contract']:
  pin=e[key];b=Path(pin['path']).read_bytes();assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256'];values.append(json.loads(b))
 a,b=values;assert {k:v for k,v in a.items()if k!='zero_rules'}=={k:v for k,v in b.items()if k!='zero_rules'};assert len(b['sources'])==len(b['zero_rules']['per_source'])==9
 return b
if __name__=='__main__':print('PASS_9_METADATA_RULES',len(load_contract()['sources']))

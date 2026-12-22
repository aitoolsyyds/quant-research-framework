import copy,hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
def checked(p):
 b=Path(p['path']).read_bytes();assert len(b)==p['bytes']and hashlib.sha256(b).hexdigest()==p['sha256'];return json.loads(b)
def load_contract():
 active=json.loads((P/'active_contract.json').read_text());original=checked(active['original_contract']);fix=checked(active['correction']);effective=checked(active['effective_contract']);expected=copy.deepcopy(original)
 expected['unit_currency_scope']=fix['new_descriptions']['unit_currency_scope'];expected['calendar_model']['clock']=fix['new_descriptions']['calendar_model.clock'];assert effective==expected
 assert effective['decision_at']=='2015-05-01T20:00:00+00:00'and '2015-05-01T20:00:00+00:00'in effective['calendar_model']['clock'];assert effective['unit_currency_scope'].startswith('days,')
 assert checked(fix['original_raw_output'])[0]['signal_available_at']==effective['decision_at'];return effective
if __name__=='__main__':print(json.dumps({'status':'PASS_ONLY_TWO_DESCRIPTIONS_CHANGED','decision_at':load_contract()['decision_at'],'producer_replays':0}))

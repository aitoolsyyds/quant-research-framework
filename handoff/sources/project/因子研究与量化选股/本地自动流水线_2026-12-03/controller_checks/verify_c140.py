"""Read back all compact sample outputs against pre-existing canonical source hashes."""
from pathlib import Path
from hashlib import sha256
import json,sys,resource,datetime
HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[1]
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CODE=NUM/'C_技术265列式有界对照入口_v140'
OUT=CODE/'real_codec_compare_eight_v1'
DEST=HERE/'c140_actual_readback.json'
assert not DEST.exists()
sys.path.insert(0,str(CODE))
import codec

def load(pin):
 p=Path(pin['path']);assert p.resolve()==p and p.stat().st_size==pin['bytes']
 b=p.read_bytes();assert sha256(b).hexdigest()==pin['sha256'];return json.loads(b)
ready=json.loads((OUT/'READY.json').read_text())
assert ready['keys']==7584 and ready['actual_price_calls']==ready['formula_calls']==0 and ready['effects'] is False
assert (HERE.parent/'technical_adapter/c140_actual/native.exit').read_text().strip()=='0'
scope=json.loads((NUM/'C_技术265列式可逆存储公开候选_v139/candidate_readset.json').read_text())
expected={x['native']:x for x in scope['exact_gzip_body_reads_once']}
assert len(expected)==8
seen=set();total=0;parts=0;rows=[]
for native in ready['native_partitions']:
 sid=native['native'];ticket=expected[sid];assert sid not in seen;seen.add(sid)
 checksum=sha256();count=0;years=[]
 for part in native['commits']:
  obj=load(part['pin']);assert obj['input']==ticket['ref'] and obj['window']==native['window']
  assert obj['canonical']==part['canonical'] and obj['keys']==part['keys']
  tabs=codec.read_partition({'window':obj['window'],**obj['tables']},64<<20)
  locators=codec.Window(tabs.pop('window'));yearhash=sha256();n=0
  for record in codec.decode(tabs,locators):
   assert record['native_security_id']==sid and record['period_id'][:4]==part['year']
   line=codec.fiscal.line(record);checksum.update(line);yearhash.update(line);n+=1
  assert yearhash.hexdigest()==obj['canonical'] and n==obj['keys'];count+=n;parts+=1;years.append(part['year'])
 assert checksum.hexdigest()==ticket['ref']['canonical_sha256'] and count==ticket['ref']['keys']==948
 total+=count;rows.append({'native':sid,'years':years,'keys':count,'source_canonical_sha256':checksum.hexdigest()})
assert total==7584 and seen==set(expected)
record={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'PASS_ALL_8_COMPACT_SAMPLES_EXACT_CANONICAL_READBACK','keys':total,'natives':8,'annual_partitions':parts,'rows':rows,'root_peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'new_storage_bytes_including_ready':sum(p.stat().st_size for p in OUT.rglob('*') if p.is_file()),'producer_peak_rss_bytes':ready['peak_rss'],'old_input_gzip_bytes':8326890,'original_paid_market_reads':0,'original_derived_gzip_rereads':0,'formula_calls':0,'effects':False,'limitations':['Shared codec decoder verified by 13 synthetic tests; independent root entry matches pre-existing source canonical hashes.','Eight prespecified artifacts only; no full-history compression or processing-speed claim.']}
with DEST.open('x') as f:f.write(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in record.items() if k!='rows'},ensure_ascii=False))

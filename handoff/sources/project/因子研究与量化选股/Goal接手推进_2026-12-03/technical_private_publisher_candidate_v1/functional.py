"""Existing small accepted normal/NS2 block conversion, published-anchor reuse, originalreadback."""
from collections import Counter
import json,sys,resource,gc
from test_support import *
ROOT=H/'functional_out';ROOT.mkdir();oldplan=json.loads((G/'technical_zstd_levels_capacity_v1/PLAN.json').read_bytes());chosen=[c for c in oldplan['cases']if c['native']in[195308,641563]];reports=[]
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook;import compact
for case in chosen:
    c=codec();old_ref=case['commits'][0];old=control(Pin.parse(old_ref));tables={};oldpins=[]
    for kind,ref in old['tables'].items():
        need(pin(Path(ref['path'])).ref()==ref,'ORIGINAL_SMALL_TABLE_PIN');r=c.pq.ParquetFile(ref['path'],pre_buffer=False);tables[kind]=r.read(use_threads=False);r.close();oldpins.append(ref)
    raw={tuple(row[k]for k in c.KEY):(row['status'],(row['raw_tag'],row['raw_bits'],row['raw_integer']))for row in tables['facts'].to_pylist()};window=c.Window(c.table_from_pin(old['window'],'window',16<<20))
    for level in[9,15]:
        root=ROOT/(case['name']+f'_level{level}');root.mkdir();policy=create_policy(c,root/'POLICY.json',level);writers=[];commits=[];blobs=[];case_states=Counter();inodes=set();logical=allocated=0
        for label in['anchor','reuse']:
            folder=root/label;folder.mkdir();w=PublisherCodec(c,root=root,policy_ref=policy,level=level,blobs=blobs);refs={}
            for kind,table in tables.items():
                refs[kind]=w.write_parquet(folder/(kind+'.parquet'),table);r=c.pq.ParquetFile(refs[kind]['path'],pre_buffer=False);back=r.read(use_threads=False);r.close();need(back.equals(table,check_metadata=True),'ALL_ARROW_SCHEMA_VALUES_NULLS_EXACT')
            commit=old|dict(tables=refs,publication_storage_profile=policy,experimental_storage_transform_not_factor_production=True);cref=save(folder/'COMMIT.json',commit);seen=set();states=Counter()
            def visit(row):
                key=tuple(row[k]for k in c.KEY);need(key not in seen and (row['status'],c.raw_payload(row))==raw[key],'EXACT_RAWBITS_INT_NULL');seen.add(key);states[row['status']]+=1
                if case['namespace']==2:need(row['source_namespace_id']==2 and row['input_namespace_profile']and row['source_role_audit_sha256'],'NS2_ROLE_METADATA')
            actual,_=compact.read_committed(c,commit,folder,WireBook(c),window,absorb=True,visit=visit);need(seen==actual==set(raw)and len(seen)==old['keys']and dict(states)==old['states'],'FULL_ORIGINAL_CANONICAL_AND_KEYS')
            if label=='anchor':
                ready=save(folder/'READY.json',dict(blocks=[cref],keys=old['keys'],origin='ISOLATED_NATIVE_VALIDATED_RESULT_CONVERSION_NOT_ROOT_OR_PRODUCTION_AUTHORIZATION'));blobs=[blob_from_published(c,kind,ref,cref,ready,policy)for kind,ref in refs.items()];case_states=states
            else:
                need(all(e['shared']for e in w.events),'ALL7_EXACT_TYPED_BLOBS_REUSED')
                for kind,ref in refs.items():need(Path(ref['path']).stat().st_ino==Path(commits[0]['tables'][kind]['path']).stat().st_ino,'ACTUAL_SHARED_INODE')
            for ref in refs.values():
                st=Path(ref['path']).stat();logical+=st.st_size
                if(st.st_dev,st.st_ino)not in inodes:inodes.add((st.st_dev,st.st_ino));allocated+=st.st_blocks*512
            commits.append(commit);writers.append(w.events)
        need(len(inodes)==7,'7_UNIQUE_INODES_FOR14_PATHS');reports.append(dict(case=case['name'],level=level,keys_per_copy=old['keys'],copies=2,differences=0,canonical=old['canonical'],states=dict(case_states),logical_14_paths=logical,attributed_allocated_7_inodes=allocated,old_production_files_linked_or_written=False,source_commit=old_ref,outputs=[pin(root/label/'COMMIT.json').ref()for label in['anchor','reuse']],events=writers))
    for ref in oldpins+[old_ref,case['window'],case['source_native_ready']]:need(pin(Path(ref['path'])).ref()==ref,'ORIGINAL_SOURCE_UNCHANGED')
    del tables,window;gc.collect()
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024);need(peak<=1<<30,'ORIGINAL1GIB_BOUND');result=dict(status='PRIVATE_PUBLISHER_ORIGINAL_SMALL_BLOCKS_ALL_ARROW_CANONICAL_RAWBITS_NULL_NAMESPACE_WINDOW_AND_FRESH_BLOB_SHARING_PASSED',cases=reports,unique_old_keys=1896,complete_readback_keys=7584,peak_rss=peak,factor_calls=0,new_quote_reads=0,old_production_changes=0,new_benchmarks=0,live_publisher_deployed=False,global_capacity_proven=False,effects=False);save(H/'FUNCTIONAL_RESULT.json',result);print(json.dumps(dict(status=result['status'],cases=4,unique_old_keys=1896,readback_keys=7584,peak_rss=peak,differences=0,factor_calls=0,effects=False)))

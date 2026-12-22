"""Accepted1896-key representation conversion and actual file lifecycle, never factor."""
from combine import *
from binding import v2,freeze_copies,parse_blob,VERSION,target_object,request_pins
from collections import Counter
import json,os,uuid,resource
G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
V1=G/'technical_private_publisher_candidate_v1';sys.path.insert(0,str(V1));from test_support import codec
c=codec();mode=sys.argv[1]
def verify_pin(ref):p.need(p.pin(Path(ref['path'])).ref()==ref,'PIN_DRIFT')
def catalogue():
    path=G/'technical_private_publisher_candidate_v3/actual_fixture_final/copied_catalogue/SEALED_CATALOGUE_V3.json';ref=p.pin(path).ref();obj=p.control(p.Pin.parse(ref));return load_catalogue(c,dict(manifest=ref,identity=v2.identity(path),blobs=tuple(parse_blob(b)for b in obj['blobs'])))
def oldrows(commit):
    expected={};byday={};win=c.Window(c.table_from_pin(commit['window'],'window',16<<20))
    def visit(row):
        expected[tuple(row[k]for k in c.KEY)]=(c.fiscal.line(row),c.raw_payload(row));byday.setdefault(row['period_id'],[]).append(row)
    sourcefolder=Path(commit['tables']['facts']['path']).parent;compact.read_committed(c,commit,sourcefolder,WireBook(c),win,absorb=True,visit=visit);return expected,byday,win
if mode=='produce':
    root=H/'converted';root.mkdir();cat=catalogue();policy=cat['blobs'][0].policy.ref();plan=json.loads((D/'PLAN.json').read_text());reports=[];proofs=[]
    # Real original run/check function definitions only; no original module import/runtime.
    annualpath=PIPE/'technical_adapter/price265_full_native_adapter_v1/annual.py';node=next(n for n in ast.parse(annualpath.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(annualpath),'exec'),ns)
    entrypath=PIPE/'technical_adapter/price265_full_native_adapter_v1/entry.py';checknode=next(n for n in ast.parse(entrypath.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');ens=dict(read_committed=compact.read_committed);exec(compile(ast.Module(body=[checknode],type_ignores=[]),str(entrypath),'exec'),ens);entry=SimpleNamespace(**ens)
    for case in plan['cases']:
        source=p.control(p.Pin.parse(case['commit']));expected,byday,oldwindow=oldrows(source);folder=root/case['name'];folder.mkdir();owned=folder/'owner';days=sorted(byday);targets={case['native']:days};appointments=[dict(observation_session=d,kind='EXISTING_ACCEPTED_OUTPUT_TRANSFORM')for d in days];req=dict(mode='ACCEPTED_OUTPUT_TRANSFORM_NOT_FACTOR',source_commit=case['commit'],window=source['window']);request=v2.save(folder/'REQUEST.json',req);inv=v2.save(folder/'INVOCATION.json',dict(version=VERSION,scope=dict(native=case['native'],days=days,kind='CONVERSION_ONLY'),request=request,appointments=appointments,targets=target_object(targets),source_pins=request_pins(req),policy=policy,catalogue=cat['manifest'],out=str(owned/'output'),stop_after=None,reference=None));pl=v2.save(folder/'PLAN.json',dict(scope=dict(geometry=p.control(p.Pin.parse(inv))['scope'],invocation=inv),output_root=str(owned),writer=case['name'],publication_token=uuid.uuid4().hex));owner=v2.create_owner(owned,pl,case['name']);reader=Reader(compact)
        invoke,check,proof=bind(ns['run'],entry,reader,WireBook,codec=c,owner_ref=owner,plan_ref=pl,writer=case['name'],catalogue=cat,policy_ref=policy,invocation_ref=inv);proofs.append(proof)
        # Exact negative admission using actual combined function, which must never enter runtime.
        try:invoke(req,folder/'WRONG_OUT',appointments=appointments,targets=targets)
        except ValueError as error:p.need(str(error)=='PRE_ANNUAL_EXACT_OUTPUT','EXPECTED_PRE_RUNTIME_REJECTION')
        else:raise AssertionError('COMBINED_ANNUAL_WRONG_OUT_ENTERED')
        p.need(not(folder/'WRONG_OUT').exists(),'NO_WRONG_OUTPUT_SIDE_EFFECT')
        admission(owner,pl,case['name'],policy,inv,cat['manifest'],req,owned/'output',appointments,targets,None,None)
        writer=OwnedCodec(c,owner_ref=owner,plan_ref=pl,writer=case['name'],catalogue=cat,policy_ref=policy);native=writer.root/str(case['native']);native.mkdir();draft=native/('.coordinates_'+uuid.uuid4().hex);newwindowref=writer.write_parquet(draft,c.table_from_pin(source['window'],'window',16<<20));windowpath=native/'coordinate_window.parquet';os.link(draft,windowpath);draft.unlink();newwindowref=p.pin(windowpath).ref();newwindow=c.Window(c.table_from_pin(newwindowref,'window',16<<20));p.need(newwindow.coordinates==oldwindow.coordinates,'WINDOW_ORDER_EXACT')
        p.need(windowpath.stat().st_ino not in [Path(b.payload.path).stat().st_ino for b in cat['blobs']],'WINDOW_NOT_SHARED')
        assembler=CompactDays(writer,WireBook(writer),newwindow,native/('.daily_compact_'+uuid.uuid4().hex))
        for day in sorted(byday,reverse=True):assembler.add(byday.pop(day))
        tables,digest,keys=assembler.finish();p.need(digest==source['canonical']and keys==set(expected),'DAILY_CANONICAL_GEOMETRY_EXACT');temporary=native/('.block_pending_'+uuid.uuid4().hex);temporary.mkdir();refs={kind:writer.write_parquet(temporary/(kind+'.parquet'),table)for kind,table in tables.items()};del tables
        candidate=source|dict(tables=refs,window=newwindowref,publication_storage_profile=policy);pubkeys,pubstates=reader(writer,candidate,temporary,assembler.book,newwindow,absorb=False);dest=native/'block_existing_geometry';final=candidate|dict(tables={kind:ref|dict(path=str(dest/(kind+'.parquet')))for kind,ref in refs.items()});v2.save(temporary/'COMMIT.json',final);os.rename(temporary,dest);cleanup=assembler.cleanup_published(dest,final,pubkeys,pubstates);writer.close();p.need(not assembler.spool.exists(),'SUCCESS_SPOOL_CLEANED_ONLY_AFTER_RENAME')
        fresh=Reader(compact);seen=set()
        def visit(row):
            key=tuple(row[k]for k in c.KEY);p.need((c.fiscal.line(row),c.raw_payload(row))==expected[key],'FULL_METADATA_RAWBITS_NS_NULL_ORDER_EQUAL');seen.add(key)
        fresh(c,final,dest,WireBook(c),newwindow,absorb=True,visit=visit);p.need(seen==keys,'ALL_KEYS_VISITED')
        # Residual/existing target refuses overwrite; no cleanup of failed data.
        resumed=OwnedCodec(c,owner_ref=owner,plan_ref=pl,writer=case['name'],catalogue=cat,policy_ref=policy)
        try:resumed.write_parquet(Path(final['tables']['facts']['path']),c.pq.read_table(final['tables']['facts']['path'],use_threads=False))
        except ValueError as error:p.need(str(error)=='OLD_TARGET_EXISTS_REFUSE','EXISTING_TARGET_REFUSAL')
        else:raise AssertionError('OVERWRITE')
        resumed.close()
        for ref in [case['commit'],source['window'],*source['tables'].values()]:verify_pin(ref)
        reports.append(dict(name=case['name'],keys=len(keys),source_commit=case['commit'],commit=p.pin(dest/'COMMIT.json').ref(),window=newwindowref,owner=owner,plan=pl,invocation=inv,policy=policy,writer=case['name'],reader_admissions=reader.events+fresh.events,spool_cleanup=cleanup,shared_tables=sum(e['shared']for e in writer.events),differences=0))
    v2.save(H/'PRODUCTION_CONVERSION_RESULT.json',dict(status='EXISTING1896_DAILY_PUBLISHER_WINDOW_RENAME_READBACK_PASSED_NOT_FACTOR',reports=reports,ast_proofs=proofs,keys=sum(r['keys']for r in reports),real_annual_calls=0,factor_calls=0,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
elif mode=='cold':
    source=json.loads((H/'PRODUCTION_CONVERSION_RESULT.json').read_text());reports=[];cat=catalogue()
    for case in source['reports']:
        verify_pin(case['commit']);old=p.control(p.Pin.parse(case['source_commit']));expected,byday,oldwin=oldrows(old);del byday;new=p.control(p.Pin.parse(case['commit']));win=c.Window(c.table_from_pin(new['window'],'window',16<<20));seen=set();reader=Reader(compact)
        def visit(row):
            key=tuple(row[k]for k in c.KEY);p.need((c.fiscal.line(row),c.raw_payload(row))==expected[key],'COLD_COMPLETE_WIRE_RAWBITS');seen.add(key)
        reader(c,new,Path(case['commit']['path']).parent,WireBook(c),win,absorb=True,visit=visit);p.need(seen==set(expected),'COLD_ALL_KEYS')
        # Reopen exact owner/lease in a genuinely separate process; no production.
        p.need(win.coordinates==oldwin.coordinates,'COLD_WINDOW_EXACT');writer=OwnedCodec(c,owner_ref=case['owner'],plan_ref=case['plan'],writer=case['writer'],catalogue=cat,policy_ref=case['policy']);writer.close();reports.append(dict(name=case['name'],keys=len(seen),differences=0,reader_admissions=reader.events))
    v2.save(H/'COLD_RECOVERY_RESULT.json',dict(status='FRESH_PROCESS_READER_AND_OWNER_LEASE_RECOVERY_PASSED_NOT_FACTOR',reports=reports,keys=sum(r['keys']for r in reports),real_annual_calls=0,factor_calls=0,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
else:raise ValueError('MODE')
print(json.dumps(dict(mode=mode,status='PASS_CONVERSION_PROTOCOL_ONLY',keys=1896,factor_calls=0,real_annual_calls=0)))

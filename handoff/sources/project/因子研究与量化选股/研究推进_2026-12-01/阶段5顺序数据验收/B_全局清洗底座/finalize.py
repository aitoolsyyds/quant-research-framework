"""Final metadata-only deliverable checks andmanifest;no implementation dispatch."""
import json,os,shlex,subprocess,importlib.util,sys,platform
from pathlib import Path
import pandas as pd,pyarrow as pa
from inventory import OUT,SOURCE,STAGE,B,D,C,read,sha,put
rows=read(OUT/'table_coverage_14.json');fields=read(OUT/'field_coverage_303.json')
identity={
 'descriptions':'documentationkey(table,indicator);notsecurity',
 'tickers':'(metadata.table,native_id,ticker);scopedentitykind,securityversusinvestor;all74722notstocks21052only',
 'sp500':'sourceeffective membershiprecords;table-scopedsource ticker;no Nasdaquniverse substitution',
 'stocks':'reuseoldnative IDandboundedordinaryaliasoverlay byphysicalref;beforeexplicitseparationnotcommonwarmup',
 'funds':'metadata.table=funds nativeID exact;not ordinaryequityqualification',
 'daily':'exactsource ticker->reviewednativecontext;unknownlocalnull;no existingMEcompletepanelassumption',
 'fundamentals':'directmetadata nativeclass reportentity;notissuer/classbridge;AR/MRseparate',
 'actions':'reuseCnative+contraIDs andsource-action ordinalnamespace;unmapped/ambiguouslocalnull',
 'events':'source ticker/date;contextnativeID optional;eventcodesdictionarynotissuermerger',
 'insiders':'nativeclass plusownername lexeme/formtype/rownumsourcekey;ownername not stablepersonID',
 'metrics':'snapshotstock/fundcontext canambiguous;exacttablecontextorunknown,notcurrentNasdaquniverse',
 'holdings':'investorid6char,securitytype+tickerproductkey;notallcommonshares;nativeIDconditionalcontext',
 'holdings_investor':'investorid6charinvestornamespace,notSHARADARsecurity',
 'holdings_ticker':'aggregatedsource ticker context;not allsecuritytypescommonshares'}
time={
 'descriptions':'documentation snapshot;no historicalpublic timestamp',
 'tickers':'firstprice!=IPO;lastupdated!=published;currentexchange/sector/SIC/maximumscalecapnotbackfilled',
 'sp500':'date role currentrefresh/historicalquarterend/addedremovedeffective;no announcement/openclose clock',
 'stocks':'observedsource date/barend;actualpubunknown,legacyavailable nextcloseassumedonly',
 'funds':'samepriceobservationpolicy asstocks;availableassumptionmustdeclared',
 'daily':'dailyvaluationobservationdate andlastupdatedsnapshot;knownactualavailabilityunknown,assumedoptionalmodel',
 'fundamentals':'ARfilingdate vsMRperioddate;calendardate/reportperiod notpublic;lastupdatednotvintagepublication;allstored',
 'actions':'date action-effective role,not universalannouncement;roleunits/publicationfromCcontract',
 'events':'date8Kfilingday;published_at unknowninstantNULL',
 'insiders':'date SECfilingday,transactiondate event;exercise/expiryfuturelegitimate;restatement form preserved',
 'metrics':'mostrecenttrade date pluslastupdated;notstoredhistoricalfeaturevintages',
 'holdings':'quarterendnotpublictime;no automatic45daylag',
 'holdings_investor':'quarterendaggregatesnotpublictime;no automatic45daylag',
 'holdings_ticker':'quarterendaggregatesnotpublictime;no automatic45daylag'}
legit={
 'descriptions':'sameindicatoracrossdifferenttables andversions legitimate',
 'tickers':'sameIDacrossdifferentmetadata.table legitimate;alternativeclasses sameissuer/name legitimate',
 'sp500':'current/historical/eventrows distinct;pairedadded/removed retained',
 'stocks':'sourcekeyticker/date conflictsflagged;overlay onlymetadata notadditionalfacts',
 'funds':'symbol/date collisionsflagged;noshareclassmerge',
 'daily':'ticker/date revisionsretained bysnapshot;no latestnonmissingcoalesce',
 'fundamentals':'dimension/date/reportperiod distinguishsourcevintages;calendardate notunique;donotdedupeMR/AR',
 'actions':'same-day differentroles/legs/components names valid;candidatekeynotglobalbusiness-eventID;do notdropacquisitionof metadata',
 'events':'preserveoriginalcodestring andparentrecord;optionaldecodedlistnotnewsourcefacts',
 'insiders':'filingowner/form/rownum essential;multipletransactionsorRESTATEDrecords notduplicates',
 'metrics':'snapshotversionseparate;notlastwriteoverwrite',
 'holdings':'ticker/investor/securitytype/quarter distinguishpositions;revisionscannotinferredbyquarter,allsource multiplicityretained',
 'holdings_investor':'date/investor productkey,revision/snapshot distinct',
 'holdings_ticker':'date/ticker productkey,revision/snapshot distinct'}
contracts=[]
for r in rows:
 fs=[f for f in fields if f['table']==r['table']]
 contracts.append({'table':r['table'],'physical_source':r['source_parquet'],'source_rows':r['rows'],'physical_surrogate':'source_snapshot/table/file_id/parquet_physical_ordinal','candidate_key_source':r['archive_audit']['primary_keys'],'candidate_key_semantics':legit[r['table']],'duplicate_action':'preserveallsourceordinals;flagtypedkeycollisions/conflicts;nevergenericDISTINCT','identity':identity[r['table']],'time':time[r['table']],'field_schemas':[{'source':f['source_field'],'normalized':f['normalized_field'],'type':f['proposed_type'],'unit':f['proposed_canonical_unit'],'conversion':f['unit_conversion'],'basis':f['adjustment_basis']} for f in fs],'reuse':r['reused_implementation'],'proposed_batch':r['batch'],'storage_completion_requirement':'allsource rows have exactrawref andtyped/null/QC per303fieldcontract;useeligibility separate','current_uniform_storage_complete':False,'historical_feature_readiness':'not inferredfromstoragecompletion;commonverified/assumed policy required'})
assert len(contracts)==14 and sum(len(t['field_schemas'])for t in contracts)==303
put('table_normalization_contracts.json',contracts)
# Verifythe interface sketch explicitly refusesruntimeuse.
spec=importlib.util.spec_from_file_location('global_reader_design_only',OUT/'reader_schema_sketch.py');m=importlib.util.module_from_spec(spec);sys.modules[spec.name]=m;spec.loader.exec_module(m)
try:m.GlobalFactReader('NOT_AN_IMPLEMENTED_CATALOG')
except NotImplementedError:pass
else:raise AssertionError('sketchmisrepresentedruntimeimplementation')
# Freshsmall-code sourceprovenance evidence,not source-row rereads.
extra=[B/'full_daily_v1/build_daily.py',STAGE.parent.parent/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/listing_life_boundaries.csv']
# Resolveexplicitly toavoid accidentalwrongrelative namespaces.
extra=[B/'full_daily_v1/build_daily.py',Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/listing_life_boundaries.csv')]
put('additional_input_bindings.json',{'files':{str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns}for p in extra},'stock_ordinal_evidence':'build_daily.py lines90..139 iteratesfrozenParquet inordersetsordinal frompriorcounts;knownandunknownbranchesexclusive','noCSVordinalinference':True})
active=[];scripts={'inventory.py','design.py','finish_inventory.py'}
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True).splitlines():
 a=line.strip().split(None,2)
 if len(a)!=3:continue
 try:args=shlex.split(a[2])
 except ValueError:continue
 if args and Path(args[0]).name.startswith('python') and any(Path(x).name in scripts and str(OUT)in str(Path(x).resolve()) for x in args[1:]) and int(a[0])!=os.getpid():active.append({'pid':int(a[0]),'command':a[2]})
assert not active
put('delivery_readback.json',{'status':'PASS_INVENTORY_AND_DESIGN_ONLY','time':pd.Timestamp.now(tz='Australia/Melbourne').isoformat(),'14tables_303fieldsexhaustive':True,'actual_sketch_NotImplementedError':True,'source_file_Parquetordinal_vs_CSVclear':True,'stockoverlay_is_metadata_notnewsourcefacts':True,'no_newfullsource_scans':True,'no_cleaning_job_started':True,'live_owned_active_processes':active,'method':'liveps exactPython+ownscriptdir;no native/vendorjobs launched','stored_record_is_persistent_not_telemetry':True})
with (OUT/'operations.jsonl').open('a')as f:f.write(json.dumps({'time':pd.Timestamp.now(tz='Australia/Melbourne').isoformat(),'actor':'B-globalbase','action':'finalmetadata/codesketchreadback','result':'PASS_INVENTORY_AND_PROPOSED_DESIGN_ONLY','evidence':'delivery_readback.json;manifest.json','newsourcejob':False},ensure_ascii=False)+'\n')
files={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)}for p in OUT.rglob('*')if p.is_file()and p.name!='manifest.json'}
put('manifest.json',{'version':'global-cleaning-inventory-design-v1','status':'PASS_INVENTORY_AND_PROPOSED_DESIGN_ONLY','stage':5,'controller_acceptance':'PENDING','inventory_complete':True,'data_cleaning_complete':False,'reader_implemented':False,'tables':14,'source_fields':303,'source_rows':204844137,'remaining_rows_to_type_or_finalize_excluding_existingstocks':159208777,'all_rows_require_common_protocol_registration':204844137,'remaining_source_fields_withoutallrow_output':293,'files':files,'new_full_source_scans':0,'GB_hashes':0,'vendor_jobs':0,'environment':{'python':platform.python_version(),'pandas':pd.__version__,'pyarrow':pa.__version__,'executable':sys.executable},'formal_project_status_not_modified':True,'next':'controllerreviewandseparateimplementationdispatch;noautomaticbatchstart'})
assert all(Path(p).stat().st_size==v['bytes']and sha(p)==v['sha256']for p,v in read(OUT/'manifest.json')['files'].items())
print(json.dumps({'status':'PASS_INVENTORY_AND_PROPOSED_DESIGN_ONLY','tables':14,'fields':303,'files':len(files),'new_scans':0,'global_cleaning_complete':False,'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))

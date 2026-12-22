def run_phase(root,phase,rx,engine,plan,cache,session,refs,geo,ns,parent,progress):
    started=time.monotonic()
    allkeys=staged_phase_axis(plan)
    scope=plan['exact_scope']
    codes=dict(launcher=LAUNCHER_SHA,runtime_config=RUNTIME_SHA,batch_axis_code=AXIS_CODE_SHA,
               empty_history_unit_members={name:ref['sha256'] for name,ref in A89_UNITS.items()},
               commit_version=COMMIT_VERSION,commit_verifier=VERIFIER_SHA,
               a73_prepare=PREPARE_SHA,a73_input_manifest=INPUT_SHA,a73_thin_manifest=THIN_SHA,
               a73_original_thinrunner=ORIGINAL_RUNNER_SHA)
    identity=sha(canonical(dict(profile=PROFILE,calculation=engine.bindings,parent=parent,
       codes=codes,bucket=scope['bucket'],year=scope['year'],axis=scope['canonical_keys_sha256'],
       target_key_count=len(allkeys))))
    need(phase == 'baseline' and identity == RETAINED_CALCULATION_ID,
         'CANDIDATE_MUST_REPRODUCE_RETAINED_CALCULATION_IDENTITY')
    d0=root/('baseline' if phase=='baseline' else 'committed')
    d0.mkdir(exist_ok=True)
    codec=rx.import_member('codec',A71,'codec.py')
    a72=rx.import_member('_a73_a72_physical',A72,'optimize.py')
    local=LocalCodec(rx,root,codec,a72,geo,settings_from_A72(rx))
    overlays=set(ns['overlay_ids'])
    unavailable=set(ns.get('unavailable_ordinary_overlay_ids',()))
    verifier=CommitVerifier(codec,geo,VERIFIER_SHA,LAUNCHER_SHA,RUNTIME_SHA,engine.origin,identity,rss,RSS_CAP,overlays)
    progress.update(stage='verify_checkpoints',verifier=verifier)
    allowed={f'{label}_{node["sequence"]:02d}':(label,node)
             for label,s in plan['phase_keys'].items() for node in s['microbatches']}
    existing={}
    for directory in sorted(d0.iterdir()):
        progress['part']=directory.name
        need(directory.is_dir() and directory.name in allowed,'UNKNOWN_CHECKPOINT_IN_COMMITTED_ROOT')
        label,node=allowed[directory.name]
        existing[directory.name]=verifier.verify(directory,label,node)
    if phase=='H2':
        need(all(tag in existing for tag,(label,_) in allowed.items() if label=='H1'),
             'INCOMPLETE_H1_PREFIX')
    schedule=['H1','H2'] if phase=='baseline' else [phase]
    counts=Counter()
    source_max=native_endpoints(scope)
    for label in schedule:
        for node in plan['phase_keys'][label]['microbatches']:
            tag=f'{label}_{node["sequence"]:02d}'
            if tag not in MISSING_BLOCKS:
                continue
            final=d0/tag
            if tag in existing:
                old=existing[tag]
                counts['skipped_existing_keys']+=old['keys']
                continue
            temp=root/(tag+'_pending_'+uuid4().hex)
            temp.mkdir()
            progress.update(stage='prepare_native_context',part=tag,table=None,native=None)
            selected={}
            local_rows=[]
            coord_pins=[]
            for n in node['native_ids']:
                progress.update(stage='read_prepared_native',native=n)
                if n in unavailable:
                    t=pa.Table.from_batches([],schema=cache.p.SCHEMA)
                else:
                    t=cache.native(n,source_max[n])
                need(len(t)<=7400 and all(d.isoformat()<=source_max[n] for d in t['date'].to_pylist()),
                     'C79_PER_NATIVE_PREFIX_BOUNDS')
                progress['stage']='write_or_verify_native_coordinates'
                p,coordinates=local.sidecar(n,t,2 if n in overlays else 1)
                local_rows.extend(coordinates)
                coord_pins.append(p)
                selected[n]=t
            by_coord={(r['namespace'],r['carrier']):tuple(r[x] for x in codec.CARRIER_NAMES[2:]) for r in local_rows}
            need(len(by_coord)==len(local_rows),'SUBGROUP_LOCAL_COORDINATE_DUPLICATE')
            geometry=codec.Geometry(geo,by_coord)
            def stream():
                for n,t in selected.items():
                    progress.update(stage='calculate_native',native=n)
                    periods=[m for m in plan['phase_keys'][label]['periods'] if n in scope['membership'][m]]
                    targets=[concrete_target(scope,n,m) for m in periods]
                    if n in unavailable:
                        counts['unavailable_overlay_keys']+=len(targets)*len(engine.catalog)
                        rows=held_overlay_rows(engine,n,t,session,refs,ns,targets,identity)
                    else:
                        counts['engine_native_calls']+=1
                        rows=engine.calculate(n,t,session,refs,ns,targets,identity)
                    for row in rows:
                        row['kernel_scope_profile']=row['scope_profile']
                        row['scope_profile']=PROFILE
                        row['commit_schema_version']=COMMIT_VERSION
                        yield row
            packed=local.pack(codec,temp,stream(),geometry,local_rows,progress)
            need(packed['keys']==node['keys'] and packed['key_sha256']==node['expected_canonical_key_sha256'],'EACH_C79_MICROBATCH_KEYS')
            # Make committed directory paths describe their final immutable location.
            for f in packed['files'].values():
                f['path']=str(final/Path(f['path']).name)
            packed.update(identity=identity,coordinate_pins=coord_pins,phase=label,part=tag,
                          result_origin=engine.origin,no_intermediate_gzip=True,**verifier.version_fields())
            progress.update(stage='publish_part_commit',native=None,table=None)
            save(temp/'commit.json',packed)
            os.rename(temp,final)
            sync(d0)
            counts['new_keys']+=packed['keys']
            progress.setdefault('committed',[]).append(tag)
            progress['new_keys']=counts['new_keys']
            print(json.dumps(dict(stage='A80_MICROBATCH_COMMITTED',pid=os.getpid(),phase=label,part=tag,
                keys=packed['keys'],scope=identity,physical_codec=True)),flush=True)
    progress.update(stage='publish_invocation_receipt',part=None,table=None,native=None)
    local_room(root)
    result=dict(identity=identity,phase=phase,bucket=scope['bucket'],year=scope['year'],
                scope_key_sha256=scope['canonical_keys_sha256'],checkpoint_owned_read_bytes=verifier.owned_bytes,
                checkpoint_control_read_bytes=verifier.control_bytes,checkpoint_validation_versions=verifier.version_fields(),pid=os.getpid(),origin=engine.origin,counts=counts,
                original_quote_opens=0,reference_cache_bytes=rx.count['references'],control_bytes=rx.count['control'],
                owned_native_events=cache.cache_physical_events,owned_cache_arrow_bytes=cache.cache_decode_bytes,
                owned_cache_encoded_bytes=getattr(cache,'encoded_bytes',None),
                emitted_intermediate_gzip=0,peak_rss_bytes=rss(),peak_rss_cap_bytes=RSS_CAP,
                runtime_config_sha256=RUNTIME_SHA,wall_s=time.monotonic()-started)
    save(root/f'invocation_{phase}_{os.getpid()}.json',result)
    print(json.dumps(dict(stage='A84_THIN_INVOCATION_DONE',pid=os.getpid(),identity=identity,
                          phase=phase,counts=counts,real=engine.origin=='REAL')),flush=True)
    return result

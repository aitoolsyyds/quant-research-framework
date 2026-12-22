"""Seal Wave 15 real output and the separately observed daily plan controls."""
from pathlib import Path
from preview import HERE, MONTHLY, PY, checked, now, pin, read, require, seal

RUN=HERE/"live_month33"


def completed(tag):
    body=read(HERE/f"{tag}.exit.json")
    require(body["native_exit"]==0 and body["pid"]>0,"NATIVE_EXIT_MOVED "+tag)
    checked(body["stdout"])
    checked(body["stderr"])
    return pin(HERE/f"{tag}.exit.json")


def shell_record(parent,tag,argv):
    exit_file=parent/f"{tag}.exit"
    require(exit_file.read_text().strip()=="0","COMMAND_EXIT_MOVED "+tag)
    return {"argv":argv,"exit_code":0,"exit_file":pin(exit_file),"stdout":pin(parent/f"{tag}.stdout"),
            "stderr":pin(parent/f"{tag}.stderr")}


def main():
    control=read(HERE/"CONTROL_EVIDENCE.json")
    exact=read(HERE/"DAILY52_EXACT_BOARD_READBACK.json")
    produced=read(RUN/"READBACK.json")
    outer=read(RUN/"NATIVE_TERMINAL.json")
    require(produced["status"]=="PASS_REAL_A_PRODUCTION_AND_INDEPENDENT_B" and outer["native_exit"]==0,
            "REAL_MONTH33_OUTPUT_NOT_ACCEPTED_LOCALLY")
    for field in ("verified","B_acceptance","B_candidate_record","outer_terminal","owner_start_identity"):
        checked(produced[field])
    command={"real_original_entry":outer["argv"],"original_entry_exit_code":outer["native_exit"],
             "run_wrapper":shell_record(HERE,"run-single",[str(PY),"-B",str(HERE/"run_single_month.py")]),
             "B_record":shell_record(RUN,"candidate",[str(PY),"-B",str(MONTHLY/"wave10/finish.py"),"record"]),
             "independent_readback":shell_record(RUN,"verify",[str(PY),"-B",str(HERE/"verify_month33.py")])}
    native={tag:completed(tag) for tag in
            ("installed_runtime","monthly_bound_preflight","monthly_33_native_plan","daily_52_native_plan",
             "daily_51_exact_completed_plan","daily_52_exact_board_plan")}
    files=["CONTROL_EVIDENCE.json","DAILY52_EXACT_BOARD_READBACK.json","RESOURCE_SNAPSHOT.json","RESOURCE_EXACT_RECHECK.json",
           "共锁准入读回.md","preview.py","exact_daily52.py","run_single_month.py","verify_month33.py"]
    inputs={k:checked(control["completed_daily51"][k]).as_posix() for k in ("result","candidate")}
    seal(HERE/"RESULT.json",{
        "status":"PASS","at":now(),"scope":"month61.33.2012",
        "scope_of_pass":"Real single MONTH61 production and B independent arithmetic passed. Parallel production remains pending.",
        "production_paths":{"monthly":produced["verified"],"candidate_B_for_central_controller":produced["B_candidate_record"],
                            "B_receipt":produced["B_acceptance"],"real_resource_ingress":pin(RUN/"PRELAUNCH.json")},
        "business_evidence":{"structure_keys":produced["structure_keys"],"independent_B_samples":produced["fixed_B_summary"],
                             "parts":produced["part_count"],"tables":produced["checkpoint_tables"],
                             "total_files_independently_hashed":len(produced["all_unique_file_pins_verified"]),
                             "all_keys_independent_arithmetic":False,
                             "canonical_identity":produced["canonical_task_identity"],
                             "full_key_sha256":produced["full_key_sha256"],"B_sample_key_sha256":produced["sample_key_sha256"]},
        "run_commands_and_exits":command,
        "native_phases":produced["phases"],
        "shared_lock":{"launch":pin(RUN/"LAUNCH.json"),"acquire":pin(RUN/"REAL_ACQUIRE.json"),
                       "held_process_identities":produced["owner_start_identity"],
                       "terminal_and_release":produced["outer_terminal"],"openers_at_exit":outer["after_exit"]["openers"],
                       "held_device":outer["real_acquisition"]["acquired_event"]["device"],
                       "held_inode":outer["real_acquisition"]["acquired_event"]["inode"]},
        "readback":pin(RUN/"READBACK.json"),"formal_rehearsal":produced["original_writer_rehearsal"],
        "read_only_preflight":{"status":"PASS","native_records":native,"inputs":inputs,
                               "daily_51_formal_axis":exact["formal"]["daily_axis"],
                               "daily_52_actual_board_only_task_identity":exact["exact_control_scheduler_identity"],
                               "daily_52_final_production_controls":exact["final_control_presence"]},
        "evidence":{name:pin(HERE/name) for name in files},
        "remaining":[
            "Central controller independently accepts the prepared original B record and decides on official posting.",
            "Next existing slot is technical native 192451, then cross26.00.2016 segment 032-040 subject to real releases.",
            "Daily52 requires final Board production configuration and B baseline, a real slot, and approved interruption recovery before prospective parallel production.",
        ],
        "boundaries":{"real_monthly33_run":True,"daily52_production_started":False,"parallel_real_production_started":False,
                      "production_version_changed":False,"formal_write":False,"clickup_write":False,"external_API_used":False},
        "clickup_task_keys":["02:F03-03"]})
    print(pin(HERE/"RESULT.json"))


if __name__=="__main__":
    main()

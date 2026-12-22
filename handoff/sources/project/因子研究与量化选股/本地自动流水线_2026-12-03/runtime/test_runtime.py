"""Run the actual v2 scheduler with a synthetic producer and the real D PID join."""

import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from configure import ADAPTERS, BASE, HEADER, HERE, PILOT, checked, control_bytes, document, write
from pipeline import argv_for, bundle_binding
from progress import make_server, pre_run_snapshot


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.binding = bundle_binding(HERE/"bundle_v1")

    def test_pilot_argv_is_direct_v2_but_full_queue_is_disabled(self):
        direct = argv_for(self.binding,"pilot","run")
        self.assertEqual(direct[3],str(BASE/"scheduler_v2/pipeline.py"))
        self.assertEqual(direct[-1],"run")
        with self.assertRaisesRegex(ValueError,"QUEUE_DISABLED"):
            argv_for(self.binding,"queue","run")
        pilot = checked(self.binding["profiles"]["pilot"]["config"])
        queue = checked(self.binding["profiles"]["queue"]["config"])
        self.assertEqual([t["id"] for t in pilot["tasks"]],[PILOT])
        self.assertEqual(len(queue["tasks"]),88)
        self.assertEqual(queue["tasks"][0],pilot["tasks"][0])
        self.assertEqual(queue["scope"],pilot["scope"])

    def test_dynamic_local_page_reads_atomic_updates_on_each_request(self):
        with TemporaryDirectory(dir=HERE,prefix="web_") as temp:
            root = Path(temp)
            binding = self.binding | {"state_dir":str(root)}
            server = make_server(binding,0)
            thread = Thread(target=server.serve_forever,daemon=True)
            thread.start()
            self.assertEqual(server.server_address[0],"127.0.0.1")
            def request(method,path="/"):
                with Connection(server.server_port) as client:
                    client.request(method,path)
                    response = client.getresponse()
                    return response.status,response.read().decode(),response.getheaders()
            try:
                status,first,_ = request("GET")
                self.assertEqual(status,200)
                self.assertIn("等待调度器首份状态快照",first)
                self.assertTrue(all(item in first for item in ("527 个定义","578 个输出分量","1,928 个计划工作单元")))
                snap = pre_run_snapshot()
                snap["counts"].update(total=1,running=1)
                snap["active_tasks"] = [{"id":"synthetic_running_1","state":"running","family":"FISCAL162"}]
                staged = root/"next.json"
                write(staged,snap)
                os.replace(staged,root/"status.json")
                status,second,headers = request("GET")
                self.assertEqual(status,200)
                self.assertIn("synthetic_running_1",second)
                self.assertNotIn("synthetic_running_1",first)
                self.assertIn("已登记 94 项用于整合预检",second)
                self.assertIn(("Cache-Control","no-store"),headers)
                snap["counts"].update(running=0,passed=1,calculated=1,check_passed=1)
                snap["active_tasks"] = []
                write(staged,snap)
                os.replace(staged,root/"status.json")
                self.assertNotIn("synthetic_running_1",request("GET")[1])
                self.assertEqual(request("HEAD")[:2],(200,""))
                self.assertEqual(request("POST")[0],405)
                self.assertEqual(request("GET","/not-a-file")[0],404)
                self.assertEqual(sorted(p.name for p in root.iterdir()),["status.json"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join()

    def test_actual_d_helper_accepts_child_pid_and_rejects_supervisor_substitution(self):
        with TemporaryDirectory(dir=HERE,prefix="pid_") as temp:
            root = Path(temp)
            output = root/"out"
            output.mkdir()
            state = root/"state"
            program = HERE/"synthetic_adapter.py"
            python = Path(sys.executable)
            from hashlib import sha256
            interpreter = {"path":str(python),"sha256":sha256(python.read_bytes()).hexdigest()}
            pins = [interpreter,control_bytes(program)[1],control_bytes(ADAPTERS/"check_fiscal.py")[1],
                    control_bytes(ADAPTERS/"entry.py")[1],control_bytes(ADAPTERS/"inventory.py")[1]]
            tasks = []
            for task_id,kind in (("a_native","native"),("b_supervisor","supervisor")):
                prefix = [str(python),"-B","-u",str(program)]
                target = str(output/task_id)
                tasks.append({"id":task_id,"family":"FISCAL162-SYNTHETIC","dependencies":[],
                              "cwd":str(root),"command":[*prefix,"compute",target,kind],
                              "check_command":[*prefix,"check",target,kind],
                              "inputs":[],"outputs":[target],"resume_policy":"fresh_only",
                              "resource_class":"production","timeout_seconds":10,"max_attempts":1})
            limits = {"production_slots":1,"comparison_slots":1,"memory_budget_bytes":512*2**20,
                      "min_free_disk_bytes":8*2**30,"classes":{
                "production":{"lane":"production","rss_bytes":128*2**20,"threads":1,"output_bytes":2**20},
                "comparison":{"lane":"comparison","rss_bytes":128*2**20,"threads":1,"output_bytes":2**20}}}
            entries = [{"role":role,"argv_prefix":prefix,
                        "pins":pins,"output_schema":"declared_outputs_v1" if role=="compute" else "validator_receipt_v1",
                        "checkpoint_safe":False,"cwd":str(root),"limits":{"rss_bytes":128*2**20,"threads":1,
                            "output_bytes":2**20,"timeout_seconds":10},
                        "tail_regex":[role,re.escape(str(output))+r"/(?:a_native|b_supervisor)","native|supervisor"]}
                       for role in ("compute","check")]
            c = write(root/"config.json",HEADER | {"tasks":tasks,"resource_limits":limits,"scope":{"origin":"ARTIFICIAL"}})
            p = write(root/"policy.json",HEADER | {"state_dir":str(state),"output_roots":[str(output)],"entries":entries})
            ready = checked(self.binding["upstream"]["scheduler_ready"])
            run = subprocess.run([str(python),"-B","-u",ready["entry"]["path"],"--config",c["path"],"--policy",
                                  p["path"],"run"],capture_output=True,text=True,timeout=25)
            self.assertEqual(run.returncode,1,run.stdout+run.stderr)
            with sqlite3.connect((state/"pipeline.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
                states = db.execute("SELECT id,state,calculated,compute_attempts,check_attempts FROM tasks ORDER BY id").fetchall()
            self.assertEqual(states,[("a_native","passed",1,1,1),("b_supervisor","failed",1,1,1)])
            attempt = state/"attempts/a_native/compute-001"
            native,_ = document(attempt/"exit.json")
            self.assertEqual(native["pid"],document(output/"a_native/attempt.json")[0]["pid"])
            self.assertNotEqual(native["pid"],native["supervisor_pid"])
            self.assertIn("fiscal_native_compute_identity",
                          (state/"attempts/b_supervisor/check-001/worker.log").read_text())
            log = {"scheduler_exit":run.returncode,"positive_adapter_exit":native["native_exit"],
                   "positive_adapter_pid":native["pid"],"positive_supervisor_pid":native["supervisor_pid"],
                   "validated_actual_helper":"check_fiscal.native_compute_exit","scope":"ARTIFICIAL_ONLY"}
            print(json.dumps(log,ensure_ascii=False),flush=True)


class Connection(http.client.HTTPConnection):
    def __init__(self,port):
        super().__init__("127.0.0.1",port,timeout=5)

    def __enter__(self):
        return self

    def __exit__(self,*_):
        self.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

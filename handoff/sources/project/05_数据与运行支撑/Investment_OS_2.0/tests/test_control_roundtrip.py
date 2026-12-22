"""Real process boundaries, deterministic inputs and private T7 state only."""
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from unittest.mock import patch

from domains.control import contracts, service, storage
from test_phase1_integration import Isolated


class ProcessTests(Isolated):
    def setUp(self):
        super().setUp()
        service.initialize_control(self.root)
        self.pins = {"task_id": "local-pack", "input_sha256": contracts.PIN, "config_version": "1.0.0"}
        self.definition = {**self.pins, "category": "test", "business_key": "contract-pack",
                           "goal": "Inspect a sealed fixture", "scope": "synthetic_only",
                           "input_refs": ["manifest.json"]}

    def process(self, *args, data=None, status=0):
        child = subprocess.run([sys.executable, "-B", *args], input=json.dumps(data), text=True,
                               timeout=30, capture_output=True, cwd=storage.PORTAL,
                               env=storage.guard.calculation_environment(self.root))
        self.assertEqual(child.returncode, status, child.stderr)
        return child

    def cli(self, action, data, write=False):
        command = ["-m", "domains.control", action, "--state-dir", str(self.root)]
        if write:
            command.append("--write")
        return json.loads(self.process(*command, data=data).stdout)

    def test_replay_from_separate_processes_and_read_back_manifests(self):
        command = ["-m", "domains.control", "contracts.pack", "--state-dir", str(self.root)]
        records = []
        for run_id in ("initial", "separate-replay"):
            child = self.process(*command, data={})
            pack = json.loads(child.stdout)
            self.assertEqual(pack["manifest_sha256"], contracts.PIN)
            fixture = pack["fixture"]["records"]
            config, ledger = fixture["config"][0], fixture["ledger"][0]
            expected = sha256((contracts.PACK_DIR / "expected.json").read_bytes()).hexdigest()
            self.assertEqual(pack["sha256"]["expected.json"], expected)
            definition = dict(self.definition, config_sha256=contracts.digest(config))
            task = self.cli("tasks.submit", definition, True)
            self.assertEqual(task["replayed"], bool(records))
            output = self.root / (run_id + ".json")
            storage.verify_state(self.root)
            output.write_text(child.stdout, encoding="utf-8")
            manifest = dict(schema_version=pack["version"], task_id=definition["task_id"],
                            run_id=run_id, component="00", source_ref="P1/manifest.json",
                            as_of=ledger["data"]["as_of"], scope=pack["purpose"],
                            command=[sys.executable, "-B", *command],
                            environment={"python":sys.version, "sqlite":sqlite3.sqlite_version},
                            code_version=sha256(Path(contracts.__file__).read_bytes()).hexdigest(),
                            config={"version":config["version"],"digest":contracts.digest(config)},
                            inputs={"manifest.json":contracts.PIN}, feedback_ids=[],
                            sample_window=[config["data"]["effective_at"], ledger["data"]["as_of"]],
                            ledger={"ledger_id":ledger["id"], "event_upper_seq":ledger["data"]["event_upper_seq"],
                                    "digest":contracts.digest(ledger)},
                            exit_code=child.returncode, evidence_ref=output.as_uri(),
                            artifacts={"expected.json":expected, "stdout":sha256(output.read_bytes()).hexdigest()})
            with self.assertRaises(ValueError):
                self.write("contracts.record_run", dict(manifest, config={"version":"1.0.0","digest":"0"*64}))
            saved = self.cli("contracts.record_run", manifest, True)
            self.assertEqual(saved["status"], "recorded")
            self.assertEqual(saved, self.call("contracts.get_run", {"run_id": run_id}))
            records.append(saved["digest"])
        comparison = self.cli("contracts.verify_run", {"run_id":"initial", "replay_id":"separate-replay"})
        self.assertEqual(comparison["status"], "match")
        self.assertEqual(comparison["digests"], records)
        self.assertEqual(len(set(comparison["evidence_refs"])), 2)
        self.assertEqual((self.root / "initial.json").read_bytes(), (self.root / "separate-replay.json").read_bytes())

    def test_process_exit_after_effect_before_ack_does_not_repeat(self):
        self.write("tasks.submit", self.definition)
        claim = dict(self.pins, worker_id="first", lease_seconds=60)
        action = {"action_key":"write-fixture", "action_sha256":sha256(b"fixture").hexdigest()}
        program = """
import json, sys, os
from pathlib import Path
from domains.control import service, storage
root = storage.verify_state(Path(sys.argv[1]))
claim, action = json.load(sys.stdin)
def write(name, data):
    return service.dispatch('tasks.' + name, data, state=root, write=True)
lease = write('claim', claim)['lease']
worker = dict(task_id=claim['task_id'], worker_id=lease['worker_id'], fence=lease['fence'])
saved = write('checkpoint', dict(worker, cursor={'index':1}, artifact_sha256=claim['input_sha256'],
                                 source='P1', evidence_ref='P1/manifest.json'))
assert saved['status'] == 'running'
grant = write('begin_action', dict(worker, **action))
assert grant['status'] == 'reserved' and not grant['external_authorization']
storage.verify_state(root)
with (root / "effect").open("xb") as f:
    f.write(b"fixture")
    f.flush()
    os.fsync(f.fileno())
os._exit(73)
"""
        self.process("-c", program, str(self.root), data=[claim,action], status=73)
        effect = self.root / "effect"
        self.assertEqual(sha256(effect.read_bytes()).hexdigest(), action["action_sha256"])
        info = self.cli("tasks.status", {"task_id":"local-pack"})
        self.assertEqual(info["pending_action"]["action_key"], action["action_key"])
        # Move the fixture clock beyond the lease, without changing the system clock.
        with patch.object(service, "datetime") as clock:
            clock.now.return_value = datetime.fromisoformat(info["lease"]["expires_at"]) + timedelta(seconds=1)
            self.assertEqual(self.write("tasks.resume", self.pins)["status"], "needs_reconciliation")
            decision = self.write("tasks.reconcile", dict(task_id="local-pack", fence=1,
                                  action_key=action["action_key"], source="fixture-sink",
                                  evidence_ref=effect.as_uri(), outcome="applied"))
            self.assertEqual(decision["status"], "applied")
            status = self.call("tasks.status", {"task_id":"local-pack"})
            self.assertEqual(status["status"], "interrupted")
            proof = dict(self.pins, recovery_token=status["recovery_token"], recovery_ref="verified:effect",
                         checkpoint_sha256=info["checkpoint_sha256"])
            self.assertEqual(self.write("tasks.resume", proof)["status"], "queued")
            next_lease = self.write("tasks.claim", dict(claim, worker_id="second"))
            self.assertEqual(next_lease["checkpoint"]["cursor"], {"index":1})
            self.assertEqual(next_lease["lease"]["fence"], 2)
            replay = self.write("tasks.begin_action", dict(action, task_id="local-pack", worker_id="second", fence=2))
            self.assertEqual(replay["status"], "already_applied")
            self.assertEqual(replay["action"]["evidence_ref"], effect.as_uri())
            self.assertEqual(effect.read_bytes(), b"fixture")

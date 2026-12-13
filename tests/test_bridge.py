import json, os, subprocess, sys, tempfile, unittest
from pathlib import Path
BRIDGE = Path(__file__).resolve().parent.parent / "bridge.py"

class BridgeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.env = {**os.environ, "WECHAT_BRIDGE_ROOT": self.tmp.name}
    def tearDown(self): self.tmp.cleanup()
    def run_cli(self, *args, expect=0):
        r = subprocess.run([sys.executable, str(BRIDGE), *args], env=self.env,
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, expect, r.stderr + r.stdout)
        return json.loads(r.stdout) if r.stdout.strip().startswith("{") else r.stdout.strip()
    def test_queue_dedup_claim_complete_status(self):
        self.run_cli("init")
        a = self.run_cli("simulate", "--text", "你好", "--message-id", "m1")
        b = self.run_cli("simulate", "--text", "你好", "--message-id", "m1")
        self.assertTrue(a["inserted"]); self.assertFalse(b["inserted"])  # dedup
        self.assertEqual(self.run_cli("hook-check"), a["task_id"])
        claimed = self.run_cli("claim", "--task-id", a["task_id"])
        self.assertEqual(claimed["task"]["text"], "你好")
        self.run_cli("claim", "--task-id", a["task_id"], expect=1)  # no double claim
        done = self.run_cli("complete", "--task-id", a["task_id"], "--text", "回复")
        self.assertEqual(done["outcome"], "sent_simulated")
        st = self.run_cli("status")
        self.assertEqual(st["task_counts"], {"sent": 1})
        self.assertFalse(st["credentials_present"])
    def test_login_prepare_does_not_scan_and_serve_needs_credentials(self):
        out = self.run_cli("login")
        self.assertEqual(out["stage"], "prepared_not_scanning")
        self.run_cli("serve", "--once", expect=1)
        self.assertEqual(self.run_cli("stop")["ok"], True)
    def test_requeue_after_fail(self):
        a = self.run_cli("simulate", "--text", "任务", "--message-id", "m2")
        self.run_cli("claim", "--task-id", a["task_id"])
        self.run_cli("fail", "--task-id", a["task_id"], "--reason", "test")
        self.assertTrue(self.run_cli("requeue", "--task-id", a["task_id"])["ok"])
        self.assertEqual(self.run_cli("hook-check"), a["task_id"])

if __name__ == "__main__":
    unittest.main()

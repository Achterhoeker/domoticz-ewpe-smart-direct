import ast
import importlib.util
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from direct_client import DirectGreeClient


class ClientTests(unittest.TestCase):
    def setUp(self):
        real_popen = subprocess.Popen

        def launch_fixture(args, **kwargs):
            args = list(args)
            args[2] = str(ROOT / "tests" / "fake_worker.py")
            return real_popen(args, **kwargs)

        self.patcher = patch("direct_client.subprocess.Popen", side_effect=launch_fixture)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.client = DirectGreeClient(python_executable=sys.executable)
        self.client.START_TIMEOUT = 3
        self.client.STOP_TIMEOUT = 0.15
        self.client.KILL_TIMEOUT = 0.15
        self.addCleanup(self.client.stop)

    def event(self, kind):
        for _ in range(20):
            event = self.client._events.get(timeout=3)
            if event["type"] == kind:
                return event
        self.fail("Expected event " + kind)

    def test_start_and_discovery_state(self):
        self.client.start()
        self.assertEqual(self.client.worker_info["greeclimate"], "fixture")
        self.assertEqual(self.event("device_found")["device"]["mac"], "aabbcc")
        state = self.event("state_update")["state"]
        self.assertEqual(state["Pow"], 1)
        self.assertEqual(state["current_temperature"], 23)

    def test_command_roundtrip(self):
        self.client.start()
        self.event("state_update")
        self.assertTrue(self.client.send_command("aabbcc", {"Pow": 0, "unknown": 7}))
        state = self.event("state_update")["state"]
        self.assertEqual(state["Pow"], 0)
        self.assertNotIn("unknown", state)

    def test_missing_device_command_reports_error(self):
        self.client.start()
        self.event("state_update")
        self.client.send_command("missing", {"Pow": 0})
        self.assertIn("missing", self.event("error")["message"])

    def test_clean_stop_reaps_child_and_joins_reader(self):
        self.client.start()
        process, reader = self.client._process, self.client._reader
        self.client.stop()
        self.assertEqual(process.returncode, 0)
        self.assertFalse(reader.is_alive())
        self.assertTrue(process.stdin.closed)
        self.assertTrue(process.stdout.closed)
        self.assertIsNone(self.client._process)
        self.assertFalse(self.client.send_command("aabbcc", {"Pow": 0}))
        self.client.stop()

    def test_stop_before_start(self):
        self.client.stop()
        self.assertFalse(self.client.send_command("aabbcc", {"Pow": 1}))

    def test_start_is_idempotent_and_can_restart(self):
        self.client.start()
        process = self.client._process
        self.client.start()
        self.assertIs(self.client._process, process)
        self.client.stop()
        self.client.start()
        self.assertNotEqual(self.client._process.pid, process.pid)

    def test_failed_start_reports_dependency_and_cleans_up(self):
        self.client.config["test_mode"] = "early_exit"
        with self.assertRaises(RuntimeError):
            self.client.start()
        self.assertIsNone(self.client._process)
        self.assertTrue(any("Missing worker dependency" in event["message"]
                            for event in self.client.drain_events()))

    def test_startup_timeout_cleans_up(self):
        self.client.config["test_mode"] = "no_ready"
        self.client.START_TIMEOUT = 0.15
        with self.assertRaises(RuntimeError):
            self.client.start()
        self.assertIsNone(self.client._process)
        self.assertIsNone(self.client._reader)

    def test_malformed_handshake_rejected(self):
        self.client.config["test_mode"] = "bad_ready"
        self.client.START_TIMEOUT = 0.15
        with self.assertRaises(RuntimeError):
            self.client.start()
        self.assertIsNone(self.client._process)

    def test_unexpected_exit_reported_and_reaped(self):
        self.client.config["test_mode"] = "crash"
        self.client.start()
        self.client._reader.join(timeout=3)
        self.assertIn("unexpectedly", self.event("error")["message"])
        process = self.client._process
        self.client.stop()
        self.assertEqual(process.returncode, 3)

    def test_non_json_output_reported_without_breaking_reader(self):
        self.client.config["test_mode"] = "malformed"
        self.client.start()
        self.assertIn("not JSON", self.event("error")["message"])
        self.assertIn("[]", self.event("error")["message"])
        self.event("state_update")

    def test_unresponsive_worker_terminated(self):
        self.client.config["test_mode"] = "hang"
        self.client.start()
        process, reader = self.client._process, self.client._reader
        self.client.stop()
        self.assertEqual(process.returncode, -15)
        self.assertFalse(reader.is_alive())

    @unittest.skipIf(sys.platform == "win32", "POSIX signal test")
    def test_worker_ignoring_terminate_killed(self):
        self.client.config["test_mode"] = "ignore_term"
        self.client.start()
        process, reader = self.client._process, self.client._reader
        self.client.stop()
        self.assertEqual(process.returncode, -9)
        self.assertFalse(reader.is_alive())

    def test_empty_command_not_sent(self):
        self.client.start()
        self.assertFalse(self.client.send_command("aabbcc", {}))

    def test_parent_pipe_eof_stops_worker(self):
        self.client.start()
        process, reader = self.client._process, self.client._reader
        process.stdin.close()
        self.assertEqual(process.wait(timeout=3), 0)
        reader.join(timeout=3)
        self.assertFalse(reader.is_alive())
        self.client.stop()

    def test_invalid_command_reports_error(self):
        self.client.start()
        self.event("state_update")
        self.client._send({"type": "invalid"})
        self.assertIn("Invalid worker command", self.event("error")["message"])

    @unittest.skipUnless(sys.platform != "win32", "POSIX nonblocking pipe test")
    def test_full_pipe_does_not_block_commands_or_stop(self):
        self.client.config["test_mode"] = "blocked_reader"
        self.client.start()
        process, reader = self.client._process, self.client._reader
        for _ in range(100):
            if not self.client.send_command("aabbcc", {"pad": "x" * 1024}):
                break
        else:
            self.fail("Expected full pipe")
        self.client.stop()
        self.assertIsNotNone(process.returncode)
        self.assertFalse(reader.is_alive())

    def test_oversized_command_rejected(self):
        self.client.start()
        self.assertFalse(self.client.send_command("aabbcc", {"pad": "x" * 100000}))

    def test_stop_flag_checked_inside_write_lock(self):
        self.client.start()
        self.client._stopping.set()
        self.assertFalse(self.client._send({"type": "command", "mac": "aabbcc", "state": {"Pow": 1}}))

    def test_invalid_interpreter_fails_without_process(self):
        self.client.python_executable = "/nonexistent/python"
        with self.assertRaises(RuntimeError):
            self.client.start()
        self.assertIsNone(self.client._process)

    def test_embedded_executable_not_used_as_python(self):
        self.client.python_executable = ""
        with patch("direct_client.sys.executable", "/usr/bin/domoticz"), \
                patch("direct_client.shutil.which", return_value="/usr/bin/python3.9") as which:
            self.assertEqual(self.client._python(), "/usr/bin/python3.9")
            self.assertTrue(which.call_args.args[0].startswith("python"))

    def test_configuration_normalized(self):
        client = DirectGreeClient(" 192.168.1.255 ", 0, 1, " AABBCC ")
        self.assertEqual(client.config, {"broadcast_address": "192.168.1.255", "discovery_wait": 1,
                                         "poll_interval": 5, "mac_filter": "aabbcc"})


class IsolationTests(unittest.TestCase):
    def test_domoticz_import_path_never_imports_native_gree_or_asyncio(self):
        code = """
import builtins, sys, types
original = builtins.__import__
def guarded(name, *args, **kwargs):
    if name.split('.')[0] in ('asyncio', '_asyncio', 'greeclimate', 'Crypto', 'netifaces'):
        raise AssertionError('Forbidden parent import: ' + name)
    return original(name, *args, **kwargs)
builtins.__import__ = guarded
sys.modules['Domoticz'] = types.ModuleType('Domoticz')
import plugin
"""
        result = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True,
                                text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_all_source_has_python39_syntax(self):
        for path in list(ROOT.glob("*.py")) + list((ROOT / "tests").glob("*.py")):
            with self.subTest(path=path.name):
                ast.parse(path.read_text(), filename=str(path), feature_version=(3, 9))


if __name__ == "__main__":
    unittest.main()
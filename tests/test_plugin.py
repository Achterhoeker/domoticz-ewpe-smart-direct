import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


class PluginTests(unittest.TestCase):
    def setUp(self):
        self.domoticz = MagicMock()
        with patch.dict(sys.modules, {"Domoticz": self.domoticz}):
            spec = importlib.util.spec_from_file_location("plugin_under_test", ROOT / "plugin.py")
            self.module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(self.module)
        self.module.Parameters = {"Mode6": "No", "Address": "", "Port": "5", "Mode1": "30",
                                  "Mode2": "/test/venv/bin/python", "Mode3": ""}
        self.module.Devices = {}
        self.plugin = self.module.EwpeSmartDirectPlugin()

    def test_start_passes_worker_interpreter_and_logs_versions(self):
        with patch.object(self.module, "DirectGreeClient") as client_class:
            client_class.return_value.worker_info = {"python": "3.9.5", "greeclimate": "2.1.4"}
            self.plugin.onStart()
            client_class.assert_called_once_with("", "5", "30", "", "/test/venv/bin/python")
            client_class.return_value.start.assert_called_once()
        self.assertIn("3.9.5", self.domoticz.Log.call_args.args[0])

    def test_failed_start_cleans_up_and_logs_worker_error(self):
        with patch.object(self.module, "DirectGreeClient") as client_class:
            client = client_class.return_value
            client.start.side_effect = RuntimeError("startup failed")
            client.drain_events.return_value = [{"type": "error", "message": "Missing dependency"}]
            self.plugin.onStart()
            client.stop.assert_called_once()
        self.assertIsNone(self.plugin.client)
        self.assertTrue(any("Missing dependency" in call.args[0] for call in self.domoticz.Error.call_args_list))

    def test_stop_waits_before_clearing_client_and_logs_duration(self):
        client = MagicMock()
        self.plugin.client = client
        client.stop.side_effect = lambda: self.assertIs(self.plugin.client, client)
        self.plugin.onStop()
        client.stop.assert_called_once()
        self.assertIsNone(self.plugin.client)
        self.assertEqual(self.domoticz.Log.call_count, 2)
        self.assertIn("seconds", self.domoticz.Log.call_args.args[0])

    def test_stop_without_client_is_safe(self):
        self.plugin.onStop()
        self.assertEqual(self.domoticz.Log.call_count, 2)

    def test_failed_command_send_reported(self):
        self.module.Devices = {1: MagicMock(DeviceID="aabbcc_switch")}
        self.plugin.devices = {"aabbcc": MagicMock()}
        self.plugin.devices["aabbcc"].handle_command.return_value = {"Pow": 1}
        self.plugin.client = MagicMock()
        self.plugin.client.send_command.return_value = False
        self.plugin.onCommand(1, "On", 0, "")
        self.domoticz.Error.assert_called_once()

    def test_heartbeat_consumes_worker_events_on_callback_thread(self):
        self.plugin.devices = {}
        self.plugin.client = MagicMock()
        self.plugin.client.drain_events.return_value = [
            {"type": "device_found", "device": {"mac": "aabbcc", "name": "Test AC"}},
            {"type": "state_update", "mac": "aabbcc", "state": {"Pow": 1}},
            {"type": "error", "message": "Worker error"},
        ]
        with patch.object(self.module, "Device") as device_class:
            self.plugin.onHeartbeat()
            device_class.return_value.handle_state.assert_called_once_with({"Pow": 1})
        self.domoticz.Error.assert_called_once_with("Worker error")


if __name__ == "__main__":
    unittest.main()
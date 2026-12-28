import asyncio
import importlib.util
from pathlib import Path
import sys
import subprocess
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location("fake_worker", ROOT / "tests" / "fake_worker.py")
fakes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fakes)
with patch.dict(sys.modules):
    fakes.install_fakes()
    spec = importlib.util.spec_from_file_location("worker_under_test", ROOT / "gree_worker.py")
    worker_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker_module)


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events = []
        self.worker = worker_module.GreeWorker(
            {"broadcast_address": "", "discovery_wait": 1, "poll_interval": 5, "mac_filter": ""},
            asyncio.get_running_loop(), self.events.append)
        self.addCleanup(self.worker.close)

    async def test_discovery_and_state_events(self):
        await self.worker._discover_and_refresh()
        self.assertEqual([event["type"] for event in self.events], ["device_found", "state_update"])
        self.assertTrue(fakes.FakeDiscovery.instances[-1].closed)

    async def test_mac_filter(self):
        self.worker.mac_filter = "other"
        await self.worker._discover_and_refresh()
        self.assertEqual(self.events, [])
        self.assertEqual(self.worker._devices, {})

    async def test_discovery_transport_closed_on_cancellation(self):
        discovery = MagicMock()
        discovery.scan = AsyncMock(side_effect=asyncio.CancelledError)
        with patch.object(worker_module, "Discovery", return_value=discovery):
            with self.assertRaises(asyncio.CancelledError):
                await self.worker._discover_and_refresh()
        discovery.close.assert_called_once()

    async def test_command_cancellation_propagates(self):
        await self.worker._discover_and_refresh()
        device = self.worker._devices["aabbcc"]
        device.push_state_update = AsyncMock(side_effect=asyncio.CancelledError)
        with self.assertRaises(asyncio.CancelledError):
            await self.worker.apply_command("aabbcc", {"Pow": 0})

    async def test_device_transport_closed_on_stop(self):
        await self.worker._discover_and_refresh()
        device = self.worker._devices["aabbcc"]
        self.worker.close()
        self.assertTrue(device.closed)
        self.assertEqual(self.worker._devices, {})

    async def test_refresh_failure_emits_error(self):
        await self.worker._discover_and_refresh()
        device = self.worker._devices["aabbcc"]
        device.update_state = AsyncMock(side_effect=OSError("network failure"))
        await self.worker._refresh_device(device)
        self.assertIn("network failure", self.events[-1]["message"])

    async def test_wait_for_empty_state_times_out(self):
        device = MagicMock(has_valid_state=False, raw_properties={})
        self.assertFalse(await self.worker._wait_for_state(device, timeout=0))

    async def test_wait_for_valid_empty_state_after_command(self):
        device = MagicMock(has_valid_state=True, raw_properties={})
        self.assertTrue(await self.worker._wait_for_state(device, timeout=0, require_non_empty=False))

    async def test_shutdown_cancels_poll_and_commands_and_closes_devices(self):
        cancelled = []
        started = []
        entered = asyncio.Event()
        fake = MagicMock()

        async def blocked():
            started.append(True)
            if len(started) == 2:
                entered.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.append(True)

        fake.poll_forever = blocked
        fake.apply_command = lambda mac, state: blocked()

        def reader(loop, queue):
            loop.call_soon_threadsafe(queue.put_nowait, {"type": "command", "mac": "aabbcc", "state": {"Pow": 1}})

        with patch.object(worker_module, "GreeWorker", return_value=fake), \
                patch.object(worker_module, "read_commands", side_effect=reader), \
                patch.object(worker_module, "version", return_value="fixture"), \
                patch.object(worker_module, "emit"):
            task = asyncio.create_task(worker_module.main(self.worker_config()))
            await asyncio.wait_for(entered.wait(), timeout=3)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(len(cancelled), 2)
        fake.close.assert_called_once()

    def worker_config(self):
        return {"broadcast_address": "", "discovery_wait": 1, "poll_interval": 5, "mac_filter": ""}


class DependencyTests(unittest.TestCase):
    @unittest.skipUnless(sys.version_info[:2] == (3, 9) and importlib.util.find_spec("greeclimate"),
                         "Python 3.9 legacy subinterpreter test with real dependencies")
    def test_domoticz_style_subinterpreter_lifecycle(self):
        # _xxsubinterpreters defaults to isolated=True, which forbids subprocess.
        # Domoticz uses Py_NewInterpreter(), equivalent to isolated=False here.
        inner = """
import sys
sys.path.insert(0, {root!r})
from direct_client import DirectGreeClient
client = DirectGreeClient(broadcast_address="127.0.0.1", discovery_wait=1,
                          python_executable={python!r})
try:
    client.start()
finally:
    client.stop()
assert client._process is None and client._reader is None
assert 'asyncio' not in sys.modules and 'greeclimate' not in sys.modules
""".format(root=str(ROOT), python=sys.executable)
        outer = """
import _xxsubinterpreters as interpreters
interpreter = interpreters.create(isolated=False)
try:
    interpreters.run_string(interpreter, {inner!r})
finally:
    interpreters.destroy(interpreter)
""".format(inner=inner)
        result = subprocess.run([sys.executable, "-c", outer], capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)

    @unittest.skipUnless(importlib.util.find_spec("greeclimate"), "optional dependency not installed")
    def test_real_worker_start_and_stop(self):
        from direct_client import DirectGreeClient
        client = DirectGreeClient(broadcast_address="127.0.0.1", discovery_wait=1,
                                  python_executable=sys.executable)
        self.addCleanup(client.stop)
        client.start()
        process, reader = client._process, client._reader
        self.assertEqual(client.worker_info["python"], sys.version.split()[0])
        client.stop()
        self.assertEqual(process.returncode, 0)
        self.assertFalse(reader.is_alive())
        self.assertFalse(any(event["type"] == "error" for event in client.drain_events()))

    @unittest.skipUnless(importlib.util.find_spec("greeclimate"), "optional dependency not installed")
    def test_installed_greeclimate_exposes_worker_api(self):
        from greeclimate.device import Device, Props
        from greeclimate.discovery import Discovery
        import inspect
        for cls in (Device, Discovery):
            self.assertIn("loop", inspect.signature(cls).parameters)
            self.assertTrue(callable(cls.close))
        self.assertIn("wait_for", inspect.signature(Discovery.scan).parameters)
        self.assertIn("bcast_ifaces", inspect.signature(Discovery.scan).parameters)
        for name in ("bind", "update_state", "push_state_update", "set_property"):
            self.assertTrue(callable(getattr(Device, name)))
        self.assertIn("Pow", {prop.value for prop in Props})


if __name__ == "__main__":
    unittest.main()
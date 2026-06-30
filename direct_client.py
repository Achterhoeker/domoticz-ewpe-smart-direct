import asyncio
import logging
import queue
import threading
from concurrent.futures import Future
from ipaddress import IPv4Address

from greeclimate.device import Device as GreeDevice
from greeclimate.device import Props
from greeclimate.discovery import Discovery


LOGGER = logging.getLogger(__name__)
PROP_BY_STATE_KEY = {prop.value: prop for prop in Props}


class DirectGreeClient:
    def __init__(self, broadcast_address="", discovery_wait=5, poll_interval=30, mac_filter=""):
        self.broadcast_address = broadcast_address.strip()
        self.discovery_wait = max(1, int(discovery_wait))
        self.poll_interval = max(5, int(poll_interval))
        self.mac_filter = mac_filter.strip().lower()
        self._devices = {}
        self._events = queue.Queue()
        self._loop = None
        self._thread = None
        self._loop_ready = threading.Event()
        self._stopped = threading.Event()
        self._poll_task = None

    def start(self):
        if self._thread is not None:
            return

        self._loop_ready.clear()
        self._stopped.clear()
        self._thread = threading.Thread(target=self._run_loop, name="gree-direct-client")
        self._thread.start()
        if not self._loop_ready.wait(timeout=5):
            thread = self._thread
            self.stop()
            raise RuntimeError(
                "direct client event loop did not start within 5 seconds"
                if thread is None or thread.is_alive()
                else "direct client worker thread exited during startup"
            )

    def stop(self):
        thread = self._thread
        loop = self._loop

        if thread is None:
            return

        if loop is not None and not loop.is_closed():
            shutdown = asyncio.run_coroutine_threadsafe(self._shutdown(), loop)
            try:
                shutdown.result(timeout=10)
            except Exception as err:
                LOGGER.warning("Failed to shut down direct client cleanly: %s", err)
            finally:
                try:
                    loop.call_soon_threadsafe(loop.stop)
                except RuntimeError:
                    LOGGER.debug("Direct client loop was already stopping")

        thread.join(timeout=10)
        if thread.is_alive():
            LOGGER.warning("Direct client worker thread did not stop within timeout")
            return

        self._stopped.wait(timeout=1)
        self._thread = None
        self._loop = None
        self._poll_task = None
        self._devices.clear()
        self._loop_ready.clear()

    def drain_events(self):
        events = []

        while True:
            try:
                events.append(self._events.get_nowait())
            except queue.Empty:
                return events

    def send_command(self, mac, state):
        if self._loop is None or self._loop.is_closed() or not state:
            return None

        return asyncio.run_coroutine_threadsafe(self._apply_command(mac, state), self._loop)

    def _run_loop(self):
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._poll_task = self._loop.create_task(self._poll_forever())
        self._loop_ready.set()

        try:
            self._loop.run_forever()
        finally:
            pending = [task for task in asyncio.all_tasks(self._loop) if not task.done()]
            for task in pending:
                task.cancel()

            if pending:
                self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))

            asyncio.set_event_loop(None)
            self._loop.close()
            self._stopped.set()

    async def _shutdown(self):
        if self._poll_task is not None:
            self._poll_task.cancel()
            await asyncio.gather(self._poll_task, return_exceptions=True)
            self._poll_task = None

        for device in list(self._devices.values()):
            transport = getattr(device, "_transport", None)
            if transport is not None:
                transport.close()

    async def _poll_forever(self):
        while True:
            try:
                await self._discover_and_refresh()
            except asyncio.CancelledError:
                raise
            except Exception as err:
                LOGGER.exception("Direct discovery/update cycle failed")
                self._emit_error(f"Direct Gree discovery/update failed: {err}")

            await asyncio.sleep(self.poll_interval)

    async def _discover_and_refresh(self):
        discovery = Discovery(loop=self._loop)
        broadcast_ifaces = [IPv4Address(self.broadcast_address)] if self.broadcast_address else None

        try:
            device_infos = await discovery.scan(wait_for=self.discovery_wait, bcast_ifaces=broadcast_ifaces)
        finally:
            transport = getattr(discovery, "_transport", None)
            if transport is not None:
                transport.close()

        for device_info in device_infos:
            if self.mac_filter and device_info.mac.lower() != self.mac_filter:
                continue

            device = self._devices.get(device_info.mac)

            if device is None:
                device = GreeDevice(device_info, loop=self._loop)
                self._devices[device_info.mac] = device
                await self._bind_device(device)
                self._events.put({
                    "type": "device_found",
                    "device": {"mac": device_info.mac, "name": device_info.name},
                })
            else:
                device.device_info = device_info

            await self._refresh_device(device)

    async def _bind_device(self, device):
        try:
            await device.bind()
        except asyncio.CancelledError:
            raise
        except Exception as err:
            raise RuntimeError(f"failed to bind {device.device_info.name} ({device.device_info.mac}): {err}") from err

    async def _refresh_device(self, device):
        try:
            await device.update_state()
            has_state = await self._wait_for_state(device)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            self._emit_error(f"Failed to refresh {device.device_info.name} ({device.device_info.mac}): {err}")
            return

        if not has_state:
            self._emit_error(
                f"No state received from {device.device_info.name} ({device.device_info.mac}) after bind/status request"
            )
            return

        self._events.put({
            "type": "state_update",
            "mac": device.device_info.mac,
            "state": self._build_state_payload(device),
        })

    async def _apply_command(self, mac, state):
        device = self._devices.get(mac)

        if device is None:
            await self._discover_and_refresh()
            device = self._devices.get(mac)

        if device is None:
            self._emit_error(f"No direct Gree device found for MAC {mac}")
            return

        try:
            for key, value in state.items():
                prop = PROP_BY_STATE_KEY.get(key)
                if prop is None:
                    LOGGER.debug("Ignoring unsupported property %s", key)
                    continue
                device.set_property(prop, value)

            await device.push_state_update()
            await device.update_state()
            await self._wait_for_state(device, require_non_empty=False)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            self._emit_error(f"Failed to send command to {device.device_info.name} ({mac}): {err}")
            return

        self._events.put({
            "type": "state_update",
            "mac": mac,
            "state": self._build_state_payload(device),
        })

    def _emit_error(self, message):
        self._events.put({"type": "error", "message": message})

    def _build_state_payload(self, device):
        state = dict(device.raw_properties)

        current_temperature = getattr(device, "current_temperature", None)
        if current_temperature is not None:
            state["current_temperature"] = current_temperature

        target_temperature = getattr(device, "target_temperature", None)
        if target_temperature is not None:
            state["target_temperature"] = target_temperature

        return state

    async def _wait_for_state(self, device, timeout=3, interval=0.1, require_non_empty=True):
        elapsed = 0.0

        while elapsed < timeout:
            if device.has_valid_state and (device.raw_properties or not require_non_empty):
                return True

            await asyncio.sleep(interval)
            elapsed += interval

        return device.has_valid_state and (device.raw_properties or not require_non_empty)
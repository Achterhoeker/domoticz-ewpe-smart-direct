"""Standalone worker: asyncio/Gree never enter the Domoticz interpreter."""

import asyncio
from importlib.metadata import version
from ipaddress import IPv4Address
import json
import logging
import os
import sys
import threading

from greeclimate.device import Device as GreeDevice, Props
from greeclimate.discovery import Discovery

PROP_BY_STATE_KEY = {prop.value: prop for prop in Props}


def emit(event):
    print(json.dumps(event), flush=True)


class GreeWorker:
    def __init__(self, config, loop, output=emit):
        self.broadcast_address = config["broadcast_address"]
        self.discovery_wait = config["discovery_wait"]
        self.poll_interval = config["poll_interval"]
        self.mac_filter = config["mac_filter"]
        self._loop = loop
        self._devices = {}
        self._output = output

    def close(self):
        for device in self._devices.values():
            device.close()
        self._devices.clear()

    async def poll_forever(self):
        while True:
            try:
                await self._discover_and_refresh()
            except asyncio.CancelledError:
                raise
            except Exception as err:
                self._emit_error("Direct Gree discovery/update failed: {}".format(err))
            await asyncio.sleep(self.poll_interval)

    async def _discover_and_refresh(self):
        discovery = Discovery(loop=self._loop)
        broadcast_ifaces = [IPv4Address(self.broadcast_address)] if self.broadcast_address else None
        try:
            device_infos = await asyncio.wait_for(
                discovery.scan(wait_for=self.discovery_wait, bcast_ifaces=broadcast_ifaces),
                timeout=max(2, self.discovery_wait + 2),
            )
        finally:
            try:
                discovery.close()
            except (AttributeError, OSError):
                pass
        for device_info in device_infos:
            if self.mac_filter and device_info.mac.lower() != self.mac_filter:
                continue
            device = self._devices.get(device_info.mac)
            if device is None:
                device = GreeDevice(device_info, loop=self._loop)
                self._devices[device_info.mac] = device
                await self._bind_device(device)
                self._output({"type": "device_found", "device": {
                    "mac": device_info.mac, "name": device_info.name,
                }})
            else:
                device.device_info = device_info
            await self._refresh_device(device)

    async def _bind_device(self, device):
        try:
            await device.bind()
        except asyncio.CancelledError:
            raise
        except Exception as err:
            raise RuntimeError("failed to bind {} ({}): {}".format(
                device.device_info.name, device.device_info.mac, err)) from err

    async def _refresh_device(self, device):
        try:
            await device.update_state()
            has_state = await self._wait_for_state(device)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            self._emit_error("Failed to refresh {} ({}): {}".format(
                device.device_info.name, device.device_info.mac, err))
            return
        if not has_state:
            self._emit_error("No state received from {} ({}) after bind/status request".format(
                device.device_info.name, device.device_info.mac))
            return
        self._output({"type": "state_update", "mac": device.device_info.mac,
                      "state": self._build_state_payload(device)})

    async def apply_command(self, mac, state):
        try:
            device = self._devices.get(mac)
            if device is None:
                await self._discover_and_refresh()
                device = self._devices.get(mac)
            if device is None:
                self._emit_error("No direct Gree device found for MAC " + mac)
                return
            for key, value in state.items():
                prop = PROP_BY_STATE_KEY.get(key)
                if prop is not None:
                    device.set_property(prop, value)
            await device.push_state_update()
            await device.update_state()
            await self._wait_for_state(device, require_non_empty=False)
            self._output({"type": "state_update", "mac": mac,
                          "state": self._build_state_payload(device)})
        except asyncio.CancelledError:
            raise
        except Exception as err:
            self._emit_error("Failed to send command to {}: {}".format(mac, err))

    def _emit_error(self, message):
        self._output({"type": "error", "message": message})

    def _build_state_payload(self, device):
        state = dict(device.raw_properties)
        for name in ("current_temperature", "target_temperature"):
            value = getattr(device, name, None)
            if value is not None:
                state[name] = value
        return state

    async def _wait_for_state(self, device, timeout=3, interval=0.1, require_non_empty=True):
        deadline = self._loop.time() + timeout
        while self._loop.time() < deadline:
            if device.has_valid_state and (device.raw_properties or not require_non_empty):
                return True
            await asyncio.sleep(interval)
        return device.has_valid_state and (device.raw_properties or not require_non_empty)


def read_commands(loop, commands):
    try:
        pending = b""
        while True:
            chunk = os.read(sys.stdin.fileno(), 4096)
            if not chunk:
                break
            pending += chunk
            while b"\n" in pending:
                raw_line, pending = pending.split(b"\n", 1)
                line = raw_line.decode("utf-8", errors="replace")
                try:
                    message = json.loads(line)
                    if not isinstance(message, dict):
                        raise ValueError("expected an object")
                except ValueError as err:
                    message = {"type": "invalid", "error": str(err)}
                loop.call_soon_threadsafe(commands.put_nowait, message)
                if message.get("type") == "stop":
                    return
    finally:
        try:
            loop.call_soon_threadsafe(commands.put_nowait, {"type": "stop"})
        except RuntimeError:
            pass


async def main(config):
    loop = asyncio.get_running_loop()
    commands = asyncio.Queue()
    worker = GreeWorker(config, loop)
    reader = threading.Thread(target=read_commands, args=(loop, commands), daemon=True)
    reader.start()
    poll = asyncio.create_task(worker.poll_forever())
    pending_commands = set()
    try:
        emit({"type": "ready", "python": sys.version.split()[0], "greeclimate": version("greeclimate")})
        while True:
            message = await commands.get()
            if message.get("type") == "stop":
                break
            if (message.get("type") == "command" and isinstance(message.get("mac"), str)
                    and isinstance(message.get("state"), dict)):
                task = asyncio.create_task(worker.apply_command(message["mac"], message["state"]))
                pending_commands.add(task)
                task.add_done_callback(pending_commands.discard)
            else:
                worker._emit_error("Invalid worker command")
    finally:
        tasks = [poll] + list(pending_commands)
        for task in tasks:
            task.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            worker.close()
            # A stop message/EOF makes read_commands return, rather than leave a
            # daemon blocked on Python's stdin lock during interpreter shutdown.
            if reader.is_alive():
                reader.join(timeout=1)


if __name__ == "__main__":
    # greeclimate 2.x configures the root logger at DEBUG on import. Override it
    # so routine diagnostics do not appear as IPC errors in Domoticz.
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING, force=True)
    asyncio.run(main(json.loads(sys.argv[1])))
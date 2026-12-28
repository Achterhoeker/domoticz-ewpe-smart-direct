"""Real subprocess fixture with fake Gree networking; never needs an AC."""

import asyncio
from enum import Enum
import json
from pathlib import Path
import signal
import sys
from types import ModuleType, SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class Props(Enum):
    POWER = "Pow"
    TEMPERATURE = "SetTem"


class FakeDevice:
    def __init__(self, info, loop=None):
        self.device_info = info
        self.raw_properties = {"Pow": 1, "SetTem": 22}
        self.has_valid_state = True
        self.current_temperature = 23
        self.target_temperature = 22
        self.closed = False

    async def bind(self):
        await asyncio.sleep(0)

    async def update_state(self):
        await asyncio.sleep(0)

    async def push_state_update(self):
        await asyncio.sleep(0)

    def set_property(self, prop, value):
        self.raw_properties[prop.value] = value

    def close(self):
        self.closed = True


class FakeDiscovery:
    instances = []

    def __init__(self, loop=None):
        self.closed = False
        self.instances.append(self)

    async def scan(self, wait_for, bcast_ifaces=None):
        await asyncio.sleep(0)
        return [SimpleNamespace(mac="aabbcc", name="Test AC")]

    def close(self):
        self.closed = True


def install_fakes():
    package = ModuleType("greeclimate")
    device = ModuleType("greeclimate.device")
    device.Device, device.Props = FakeDevice, Props
    discovery = ModuleType("greeclimate.discovery")
    discovery.Discovery = FakeDiscovery
    sys.modules.update({"greeclimate": package, "greeclimate.device": device,
                        "greeclimate.discovery": discovery})


if __name__ == "__main__":
    config = json.loads(sys.argv[1])
    mode = config.get("test_mode", "normal")
    if mode == "early_exit":
        print("Missing worker dependency", flush=True)
        sys.exit(2)
    if mode == "no_ready":
        for line in sys.stdin:
            if json.loads(line).get("type") == "stop":
                break
        sys.exit(0)
    if mode in ("hang", "ignore_term", "crash", "bad_ready", "blocked_reader"):
        if mode == "ignore_term":
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        ready = {"type": "ready", "python": "fixture", "greeclimate": "fixture"}
        if mode == "bad_ready":
            ready.pop("python")
        print(json.dumps(ready), flush=True)
        if mode == "crash":
            sys.exit(3)
        if mode == "blocked_reader":
            signal.pause()
        for line in sys.stdin:
            pass
        sys.exit(0)
    if mode == "malformed":
        print("not JSON\n[]", flush=True)
    install_fakes()
    import gree_worker
    gree_worker.version = lambda package: "fixture"
    asyncio.run(gree_worker.main(config))
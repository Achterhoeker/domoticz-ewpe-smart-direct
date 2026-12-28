# EwpeSmart Direct - Domoticz Python Plugin
Python plugin for Domoticz to control ewpe-smart powered air conditioners directly over the local network, without an MQTT bridge, using [greeclimate](https://github.com/cmroche/greeclimate).

This repository is a fork and derivative of the original MQTT-based plugin by Stanislav Demydiuk: [stas-demydiuk/domoticz-ewpe-smart-mqtt-plugin](https://github.com/stas-demydiuk/domoticz-ewpe-smart-mqtt-plugin).
The original project provides MQTT-based EWPE Smart integration; this fork replaces that transport with direct local-network control.

![gree-plugin](https://user-images.githubusercontent.com/2734836/49314936-aeffd700-f4f4-11e8-96a7-11310dac543c.PNG)

## Prerequisites

Python 3.9 or newer is supported. Direct control runs in a **separate Python
process**, not in Domoticz's embedded Python interpreter. This keeps
greeclimate, asyncio and their native dependencies out of the Airco plugin's
Domoticz subinterpreter. No MQTT bridge is required.

Install the dependencies into the Python environment used by that worker (see
Installation). The requirements pin greeclimate 2.1.4 on Python 3.9 and 3.2.0
on newer Python versions; installing an unpinned latest greeclimate does **not**
support Python 3.9. Building netifaces can require a C compiler and Python
development headers on the host.

The Domoticz host must be on the same local network as the air conditioners.

## Installation

1. Clone repository into your domoticz plugins folder
```
cd domoticz/plugins
git clone https://github.com/Achterhoeker/domoticz-ewpe-smart-direct.git ewpe-smart-direct
```
2. Create an isolated worker environment and install its dependencies:
```
cd ewpe-smart-direct
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```
Use python3.9 instead of python3 if the worker must use Python 3.9. Some Linux
distributions require the matching python3-venv package first.
3. Restart domoticz
4. Go to "Hardware" and add "EwpeSmart Air Conditioners Direct". Set
	**Worker Python executable** to the absolute path of the environment's
	.venv/bin/python (for example, /home/ronald/domoticz/plugins/ewpe-smart-direct/.venv/bin/python).
	The Domoticz service account must be able to execute it and read the plugin.
5. Optionally set a broadcast address, discovery wait, poll interval, or MAC filter.

## Configuration notes

- Broadcast address: set this to the broadcast address of the LAN where the air conditioners are reachable, for example 192.168.2.255.
- MAC filter: leave this empty to auto-discover and manage all supported Gree or EWPE units on the same network.
- Single-unit setup: for one known air conditioner, setting the MAC filter is recommended so the plugin only binds to that unit.
- Multi-unit setup: if you have two or more supported units, leave the MAC filter empty and the plugin will create Domoticz devices for each discovered MAC address.
- Poll interval: lower values refresh state faster but generate more network traffic.
- Worker Python executable: an absolute interpreter path is recommended. When
	empty, the plugin uses a standalone Python matching Domoticz's major/minor
	version if available, otherwise python3. It never launches the Domoticz
	executable as Python. Dependencies must be installed in that interpreter,
	not just in a different shell environment.

## Process lifecycle and shutdown

Domoticz exchanges JSON events/commands with the worker over local pipes. The
only plugin thread reads those events; Domoticz device updates remain in the
heartbeat callback. Discovery, binding, state mapping and network control
remain direct Gree operations in the worker.

Startup logs the worker Python and greeclimate versions. Missing dependencies
and worker failures are reported in the Domoticz log. A failed worker does not
automatically restart: restart the hardware/plugin after resolving the error.

On stop, the plugin logs entry, requests cancellation and transport cleanup,
and waits up to 5 seconds for normal exit. If necessary it terminates the
worker, waits another 2 seconds, then kills and reaps it. The IPC reader is
joined before onStop returns. OS-level process reaping is not a hard deadline.
The final log includes elapsed time. No live asyncio thread is left inside
Domoticz during its interpreter teardown.

This isolates the shared-native-asyncio risk observed with Python 3.9 plugin
subinterpreters. It still needs validation on the affected Domoticz host;
the original SIGSEGV's exact cause has not been proven. It does not shorten
the shutdown of other hardware such as Zigbee.

## Plugin update

1. Stop domoticz
2. Go to plugin folder and pull new version
```
cd domoticz/plugins/ewpe-smart-direct
git pull
```
3. Update worker dependencies using the same worker interpreter:
```
.venv/bin/python -m pip install -r requirements.txt
```
4. Start domoticz. Deploy the whole plugin, including gree_worker.py, rather
than copying only plugin.py.

## Tests

The standard-library unittest suite runs without Domoticz or an air conditioner:
```
python -m unittest discover -s tests -v
```
Tests use real subprocesses with fake Gree networking to check discovery/state
events, command round trips, import isolation, failed startup, unexpected exit,
cooperative stop, terminate/kill fallback, process reaping and reader cleanup.
Worker tests cover transport cleanup and task cancellation. An additional API
test and real-worker startup/stop test run when requirements are installed.
On Python 3.9, a separate test also starts and stops the client in a legacy
subinterpreter, then destroys that interpreter as Domoticz does.

GitHub Actions installs the requirements and tests Python 3.9 through 3.14 on
every push and pull request. The runner is pinned to Ubuntu 24.04 so Python
3.9 remains available.

## Supported devices
All devices which can be controlled via EWPE Smart or Gree+ app should be supported, including:

- Gree: Smart, U-CROWN series
- Cooper&Hunter: Supreme, Vip Inverter, ICY II, Arctic, Alpha, Alpha NG, Veritas, Veritas NG series
- EcoAir X series

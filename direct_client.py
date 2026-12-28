"""Domoticz-side IPC only: never import asyncio or greeclimate here."""

import json
import logging
import os
from pathlib import Path
import queue
import shutil
import subprocess
import sys
import threading

LOGGER = logging.getLogger(__name__)


class DirectGreeClient:
    START_TIMEOUT = 10
    STOP_TIMEOUT = 5
    KILL_TIMEOUT = 2

    def __init__(self, broadcast_address="", discovery_wait=5, poll_interval=30,
                 mac_filter="", python_executable=""):
        self.config = {
            "broadcast_address": broadcast_address.strip(),
            "discovery_wait": max(1, int(discovery_wait)),
            "poll_interval": max(5, int(poll_interval)),
            "mac_filter": mac_filter.strip().lower(),
        }
        self.python_executable = python_executable.strip()
        self._events = queue.Queue()
        self._ready = threading.Event()
        self._stopping = threading.Event()
        self._write_lock = threading.Lock()
        self._process = None
        self._reader = None
        self.worker_info = None
        self._pipe_buf = 4096

    def _python(self):
        if self.python_executable:
            executable = shutil.which(self.python_executable)
            if executable is None:
                raise RuntimeError("Worker Python executable not found: " + self.python_executable)
            return executable
        # In embedded Python, sys.executable can be the Domoticz binary.
        if sys.executable and Path(sys.executable).name.lower().startswith("python"):
            return sys.executable
        for name in ("python{}.{}".format(*sys.version_info[:2]), "python3"):
            executable = shutil.which(name)
            if executable:
                return executable
        raise RuntimeError("No standalone Python found; configure Worker Python executable")

    def start(self):
        if self._process is not None:
            return
        self._ready.clear()
        self._stopping.clear()
        self.worker_info = None
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"
        worker = Path(__file__).resolve().with_name("gree_worker.py")
        self._process = subprocess.Popen(
            [self._python(), "-u", str(worker), json.dumps(self.config)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8",
            errors="replace", bufsize=1, env=env,
        )
        try:
            if os.name == "posix":
                fd = self._process.stdin.fileno()
                self._pipe_buf = os.fpathconf(fd, "PC_PIPE_BUF")
                os.set_blocking(fd, False)
            self._reader = threading.Thread(target=self._read_events, name="gree-ipc-reader")
            self._reader.start()
            if not self._ready.wait(self.START_TIMEOUT) or self.worker_info is None:
                raise RuntimeError("Gree worker failed to start; check dependency/error events")
        except BaseException:
            self.stop()
            raise

    def _read_events(self):
        try:
            for line in self._process.stdout:
                try:
                    event = json.loads(line)
                    if not isinstance(event, dict) or not isinstance(event.get("type"), str):
                        raise ValueError("not an event object")
                except (ValueError, TypeError):
                    self._events.put({"type": "error", "message": "Gree worker: " + line.rstrip()})
                    continue
                if event["type"] == "ready":
                    if not all(isinstance(event.get(key), str) for key in ("python", "greeclimate")):
                        self._events.put({"type": "error", "message": "Invalid Gree worker startup event"})
                        continue
                    self.worker_info = event
                    self._ready.set()
                else:
                    self._events.put(event)
        finally:
            if not self._stopping.is_set():
                self._events.put({"type": "error", "message": "Gree worker exited unexpectedly"})
            self._ready.set()

    def _send(self, message):
        with self._write_lock:
            if self._stopping.is_set() and message.get("type") != "stop":
                return False
            if self._process is None or self._process.poll() is not None:
                return False
            try:
                line = json.dumps(message) + "\n"
                if os.name == "posix":
                    data = line.encode("utf-8")
                    # An atomic nonblocking write cannot strand a Domoticz
                    # callback when a hung worker stops reading its pipe.
                    if len(data) > self._pipe_buf:
                        return False
                    return os.write(self._process.stdin.fileno(), data) == len(data)
                self._process.stdin.write(line)
                self._process.stdin.flush()
                return True
            except (BrokenPipeError, OSError, ValueError):
                return False

    def send_command(self, mac, state):
        if self._stopping.is_set() or not state:
            return False
        return self._send({"type": "command", "mac": mac, "state": state})

    def drain_events(self):
        events = []
        while True:
            try:
                events.append(self._events.get_nowait())
            except queue.Empty:
                return events

    def stop(self):
        self._stopping.set()
        process = self._process
        if process is None:
            return
        try:
            if process.poll() is None:
                self._send({"type": "stop"})
                try:
                    process.wait(timeout=self.STOP_TIMEOUT)
                except subprocess.TimeoutExpired:
                    LOGGER.warning("Gree worker did not stop cooperatively; terminating")
                    try:
                        process.terminate()
                    except ProcessLookupError:
                        pass
                    try:
                        process.wait(timeout=self.KILL_TIMEOUT)
                    except subprocess.TimeoutExpired:
                        LOGGER.warning("Gree worker did not terminate; killing")
                        try:
                            process.kill()
                        except ProcessLookupError:
                            pass
                        process.wait()
            else:
                process.wait()
        finally:
            if process.poll() is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                process.wait()
            # Never return to Domoticz teardown with a Python reader still alive.
            if self._reader is not None and self._reader.ident is not None:
                self._reader.join()
            for stream in (process.stdin, process.stdout):
                if stream is not None:
                    stream.close()
            self._process = None
            self._reader = None
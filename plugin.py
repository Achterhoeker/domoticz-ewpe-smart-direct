"""
<plugin key="EwpeSmartDirect" name="EwpeSmart Air Conditioners Direct" version="2.0.0">
    <description>
            Plugin to control EwpeSmart powered air conditioners directly over the local network including:
      <ul>
        <li>Gree series with WiFi: Smart, U-CROWN</li>
        <li>Cooper&amp;Hunter series with WiFi: Supreme, Vip Inverter, ICY II, Arctic, Alpha, Alpha NG, Veritas, Veritas NG, ...</li>
        <li><a href="https://www.ecoair.org/x-series-inverter-air-conditioning">EcoAir X series</a></li>
      </ul>
    </description>
    <params>
                <param field="Address" label="Broadcast address (optional)" width="300px" required="false" default=""/>
                <param field="Port" label="Discovery wait (seconds)" width="150px" required="true" default="5"/>
                <param field="Mode1" label="Poll interval (seconds)" width="150px" required="true" default="30"/>
                <param field="Mode3" label="Device MAC filter (optional)" width="300px" required="false" default=""/>
        <param field="Mode6" label="Debug" width="75px">
            <options>
                <option label="Verbose" value="Verbose"/>
                <option label="True" value="Debug"/>
                <option label="False" value="No" default="true" />
            </options>
        </param>
    </params>
</plugin>
"""
import Domoticz
from device import Device
from direct_client import DirectGreeClient


class EwpeSmartDirectPlugin:
    client = None

    def onStart(self):
        self.debugging = Parameters["Mode6"]

        if self.debugging == "Verbose":
            Domoticz.Debugging(2+4+8+16+64)
        if self.debugging == "Debug":
            Domoticz.Debugging(2)

        self.devices = {}
        broadcast_address = Parameters["Address"].strip()
        discovery_wait = Parameters["Port"].strip()
        poll_interval = Parameters["Mode1"].strip()
        mac_filter = Parameters["Mode3"].strip()

        try:
            self.client = DirectGreeClient(broadcast_address, discovery_wait, poll_interval, mac_filter)
            self.client.start()
        except Exception as err:
            self.client = None
            Domoticz.Error("Failed to start direct EWPE/Gree controller: {}".format(err))
            Domoticz.Error("Install dependency with: pip install greeclimate")

        Domoticz.Debug("onStart called")

    def onStop(self):
        Domoticz.Debug("onStop called")
        if self.client is not None:
            self.client.stop()
            self.client = None

    def onCommand(self, Unit, Command, Level, Color):
        Domoticz.Debug("onCommand: " + Command + ", level (" + str(Level) + ") Color:" + Color)
        [mac, alias] = Devices[Unit].DeviceID.split('_')

        if mac in self.devices:
            state = self.devices[mac].handle_command(alias, Command, Level, Color)
            if self.client is not None:
                self.client.send_command(mac, state)

    def onHeartbeat(self):
        self._drain_events()

    def _drain_events(self):
        if self.client is None:
            return

        for event in self.client.drain_events():
            event_type = event.get("type")

            if event_type == "device_found":
                device_info = event["device"]
                mac = device_info["mac"]

                if mac not in self.devices:
                    Domoticz.Log('Discovered direct device ' + device_info['name'].strip() + ' (MAC: ' + mac + ')')
                    self.devices[mac] = Device(Devices, device_info)

            elif event_type == "state_update":
                mac = event["mac"]
                if mac in self.devices:
                    self.devices[mac].handle_state(event["state"])

            elif event_type == "error":
                Domoticz.Error(event["message"])


global _plugin
_plugin = EwpeSmartDirectPlugin()


def onStart():
    global _plugin
    _plugin.onStart()


def onStop():
    global _plugin
    _plugin.onStop()


def onCommand(Unit, Command, Level, Color):
    global _plugin
    _plugin.onCommand(Unit, Command, Level, Color)


def onHeartbeat():
    global _plugin
    _plugin.onHeartbeat()

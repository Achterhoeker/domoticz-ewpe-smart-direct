# EwpeSmart Direct - Domoticz Python Plugin
Python plugin for Domoticz to control ewpe-smart powered air conditioners directly over the local network, without an MQTT bridge, using [greeclimate](https://github.com/cmroche/greeclimate).

This repository is a fork and derivative of the original MQTT-based plugin by Stanislav Demydiuk: [stas-demydiuk/domoticz-ewpe-smart-mqtt-plugin](https://github.com/stas-demydiuk/domoticz-ewpe-smart-mqtt-plugin).
The original project provides MQTT-based EWPE Smart integration; this fork replaces that transport with direct local-network control.

![gree-plugin](https://user-images.githubusercontent.com/2734836/49314936-aeffd700-f4f4-11e8-96a7-11310dac543c.PNG)

## Prerequisites

Install the direct control dependency on the Domoticz host:

```
pip install greeclimate
```

The Domoticz host must be on the same local network as the air conditioners.

## Installation

1. Clone repository into your domoticz plugins folder
```
cd domoticz/plugins
git clone https://github.com/Achterhoeker/domoticz-ewpe-smart-direct.git ewpe-smart-direct
```
2. Restart domoticz
3. Go to "Hardware" page and add new item with type "EwpeSmart Air Conditioners Direct"
4. Optionally set a broadcast address override, discovery wait, poll interval, or a MAC filter in the plugin settings

## Configuration notes

- Broadcast address: set this to the broadcast address of the LAN where the air conditioners are reachable, for example 192.168.2.255.
- MAC filter: leave this empty to auto-discover and manage all supported Gree or EWPE units on the same network.
- Single-unit setup: for one known air conditioner, setting the MAC filter is recommended so the plugin only binds to that unit.
- Multi-unit setup: if you have two or more supported units, leave the MAC filter empty and the plugin will create Domoticz devices for each discovered MAC address.
- Poll interval: lower values refresh state faster but generate more network traffic.

## Plugin update

1. Stop domoticz
2. Go to plugin folder and pull new version
```
cd domoticz/plugins/ewpe-smart-direct
git pull
```
3. Start domoticz

## Supported devices
All devices which can be controlled via EWPE Smart or Gree+ app should be supported, including:

- Gree: Smart, U-CROWN series
- Cooper&Hunter: Supreme, Vip Inverter, ICY II, Arctic, Alpha, Alpha NG, Veritas, Veritas NG series
- EcoAir X series

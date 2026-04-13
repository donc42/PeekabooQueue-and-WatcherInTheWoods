# BleWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import asyncio
import threading 
from queue import Queue
import weakref
from peekabooqueue import PeekabooQueue
import time
import threading
from pydbus import SystemBus
from gi.repository import GLib

debug = False

class BLEWatcher:
    def __init__(self, blename, outputq):
        self.outputq = outputq
 
        self.blename=blename
 
        self.bus = SystemBus()

        # Start GLib main loop in background thread
        self.loop = GLib.MainLoop()
        threading.Thread(target=self.loop.run, daemon=True).start()

        mngr = self.bus.get('org.bluez', '/')
        objects = mngr.GetManagedObjects()

        self.adapter_path = None

        for path, ifaces in objects.items():
            if 'org.bluez.Adapter1' not in ifaces:
                continue

            props = ifaces['org.bluez.Adapter1']

            powered = props.get("Powered", False)
            address = props.get("Address")
            name = props.get("Name")

            if debug:
                print(f"Found adapter: {path}, powered={powered}, addr={address}, name={name}")

            if powered:
                self.adapter_path = path
                break

        if not self.adapter_path:
            raise RuntimeError("No powered Bluetooth adapter found")

        self.adapter = self.bus.get('org.bluez', self.adapter_path)
        if debug:
            print("Using adapter:", self.adapter_path)

        # Start discovery
        self.adapter.SetDiscoveryFilter({
            'Transport': GLib.Variant('s', 'le'),
             'DuplicateData': GLib.Variant('b', True),
             'Discoverable': GLib.Variant('b', True),
        })
        self.adapter.StartDiscovery()

        if debug:
            print("Scanning for BLE devices...\n")
        time.sleep(5)  # Give it a few seconds to discover 

        objects = mngr.GetManagedObjects()

        # Find all managed objects
        self.MAC = None

        for path, interfaces in objects.items():
             if 'org.bluez.Device1' in interfaces:
                 device = interfaces['org.bluez.Device1']
                 addr = device.get('Address', '??:??:??:??:??:??')
                 #name = device.get('Name', 'Unknown')
                 name = device.get('Alias') or device.get('Name') or 'Unknown'
                 rssi = device.get('RSSI', 'N/A')
                 if debug:
                     print(f"{name:30s} {addr}  RSSI={rssi}")
                 if name.startswith(self.blename):
                     self.MAC = addr
                     break

        self.adapter.StopDiscovery()
        time.sleep(0.5) #let it really stop

        if self.MAC is None: #not found
            raise RuntimeError("BLE device not found")

        if debug:
            print(f"MAC={self.MAC}")
        dev_path = f"{self.adapter_path}/dev_{self.MAC.replace(':', '_')}"
        self.device = self.bus.get('org.bluez', dev_path)

        if debug:
            print("Connecting...")
        self.device.Connect()

        # Wait for services to resolve
        if debug:
            print("Waiting for services...")
        while True:
            objs = mngr.GetManagedObjects()
            dev_props = objs[dev_path]['org.bluez.Device1']
            if dev_props.get("ServicesResolved"):
               break
            time.sleep(0.2)

        if debug:
            print("Services resolved.")

        self.read_UUID = None
        self.write_UUID = None

        objs = mngr.GetManagedObjects()

        for path, ifaces in objs.items():
            if 'org.bluez.GattCharacteristic1' in ifaces:
                char = ifaces['org.bluez.GattCharacteristic1']
                #print(path, char.get("UUID"), char.get("Flags"))
                flags = char.get("Flags")
                if 'notify' in flags and 'read' in flags:
                    self.read_UUID = char.get("UUID")
                if 'write' in flags and 'write-without-response' in flags:
                    self.write_UUID = char.get("UUID")

        if debug:
            print(f"read_UUID={self.read_UUID} write UUID={self.write_UUID}")
        if self.read_UUID is None or self.write_UUID is None:
            raise RuntimeError("Characteristics uuid not found")

        # Find characteristics
        self.write_char = None
        self.notify_char = None

        objs = mngr.GetManagedObjects()

        for path, ifaces in objs.items():
            if path.startswith(dev_path) and 'org.bluez.GattCharacteristic1' in ifaces:
                char = ifaces['org.bluez.GattCharacteristic1']
                uuid = char['UUID']
                if uuid == self.write_UUID:
                   self.write_char = self.bus.get('org.bluez', path)
                elif uuid == self.read_UUID:
                   self.notify_char = self.bus.get('org.bluez', path)

        if not self.write_char or not self.notify_char:
            raise RuntimeError("Characteristics not found")

        if debug:
            print("Characteristics found.")

        self.bus.subscribe(
           iface="org.freedesktop.DBus.Properties",
           signal="PropertiesChanged",
           arg0="org.bluez.GattCharacteristic1",
           signal_fired=self.on_props_changed
        )

        self.notify_char.StartNotify()
 
    def on_props_changed(self,sender, object_path, iface, signal, params):
        # params is a tuple unpacked from the DBus payload
        # For PropertiesChanged, params looks like:
        # (interface_name, changed_dict, invalidated_list)

        iface_name, changed, invalidated = params

        #print(f"on_props_changed from {object_path}: {changed}")

        if "Value" in changed:
            data = bytes(changed["Value"])
            #print("Notify:", data)
            self.outputq.put(data)

    def disconnect(self):
        self.notify_char.StopNotify()
        self.device.Disconnect()
 
    #data is in byte format not string
    def write(self, data):
       self.write_char.WriteValue(list(data), {})

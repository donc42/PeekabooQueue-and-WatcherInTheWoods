# CanWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

from blewatcher import BLEWatcher
import struct

class CANWatcher(BLEWatcher):

    FORMAT = '<HB'  # uint16_t CAN ID, uint8_t DLC
    def __init__(self, blename, outputq):
        self.outputq = outputq
 
        self.blename=blename
 
    def __init__(self, blename, outputq):
        super().__init__(blename, outputq)

    def send(self, can_id, data_bytes):
        dlc = len(data_bytes)
        assert dlc <= 8
        payload = struct.pack(self.FORMAT, can_id, dlc) + data_bytes
        self.write(payload)

    def recv(self):
        raw = self.outputq.get()
        can_id, dlc = struct.unpack(self.FORMAT, raw[:3])
        data = raw[3:3+dlc]
        return can_id, dlc, data
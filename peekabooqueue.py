# PeekabooQueue 
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import threading
import types
import queue

class ShutDown(Exception): pass
class Empty(Exception): pass

peekaboo_done = "__PEEKABOO_DONE__"

class PeekabooQueue(queue.Queue):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.is_shutdown = False

        self.QInsertEvent = threading.Event()
        self._evt_lock = threading.Lock()


    def put(self, item, block=True, timeout=None):
        with self._evt_lock:
            rslt = super().put(item, block, timeout)
            self.QInsertEvent.set()
        return rslt

    def get(self, block=True, timeout=None):
        rslt = super().get(block, timeout)
        with self._evt_lock:
            if super().qsize() == 0: #no more data
                self.QInsertEvent.clear()
        return rslt

 
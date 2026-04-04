# SignalWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import threading
import weakref

class SocketWatcher:
    def __init__(self, sock, outputq):
        self.sock = sock
        self.wr_outputq = weakref.ref(outputq)
        self.shutdown = False
        self.thread = threading.Thread(target=self.watch_socket)
        self.thread.start()

    def watch_socket(self):
        while not self.shutdown:
            try:
                data = self.sock.recv(4096)
                if not data:
                    break  # closed
                q = self.wr_outputq()
                if q is not None:
                    q.put(data)
            except Exception:
                break

    def send(self, data):
        self.sock.sendall(data)

    def close(self):
        self.shutdown = True
        try: self.sock.shutdown(self.sock.SHUT_RDWR)
        except: pass
        self.sock.close()
        #self.thread.join()

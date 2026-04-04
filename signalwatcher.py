# SignalWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

from peekabooqueue import PeekabooQueue
import signal

class SignalWatcher:
    def __init__(self, queue, signals=None):
        self.queue = queue
        self.signals = signals or [signal.SIGINT, signal.SIGTERM, signal.SIGUSR1, signal.SIGHUP]
        for sig in self.signals:
            signal.signal(sig, self._handler)

    def _handler(self, signum, frame):
        self.queue.put_nowait([signum, signal.Signals(signum).name, frame])
        

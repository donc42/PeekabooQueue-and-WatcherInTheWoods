# TimeWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import time
import weakref
import threading

class TimeWatcher:
    QInsertEvent = object()  # sentinel for use in watcher.wait

    def __init__(self, outputq, tick=None, oneshot=None):
        assert (tick is not None) ^ (oneshot is not None), "Specify either 'tick' or 'oneshot', not both."
        self.wr_outputq = weakref.ref(outputq)
        self.tick = tick
        self.oneshot = oneshot

        self.thread = threading.Thread(target=self.time_wait, daemon=True)
        self.thread.start()

    def time_wait(self):
        # Timeout logic: wait until the expected time passes
        while True:
            now = time.time()
            if self.oneshot:
                delay = self.oneshot
                print(f"one shot={delay}")
                timer_type = "oneshot"
            else:
                delay = self.tick
                timer_type = "tick"

            # Don't block past global shutdown period
            time.sleep(delay)
            #now return event
            self.wr_outputq().put((timer_type, delay))
            if self.oneshot:
                return #only one timer event
            #go back and wait again
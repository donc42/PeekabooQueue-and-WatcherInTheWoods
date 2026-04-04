# WatcherThread for WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import threading
import weakref
import queue
from peekabooqueue import PeekabooQueue

LONG_TIMEOUT = 60 #if a object is deleted by caller it won't be detected until this time expires. then the weakreference will be detected and the thread will exit

class WatcherThread:
    def __init__(self, wr_obj, wait_function):
        self.wr_obj = wr_obj
        self.wait_function = wait_function
        self.index = None #index will be set when thread is activated by Wait()
        self.wr_control_q = None

        self.shut_down = False

        self.activate_event = threading.Event()
        
        self.thread = threading.Thread(target=self.watcher_thread, daemon=True)
        self.thread.daemon = True
        self.thread.start()

    def get_thread(self):
        return self.thread
    
    def activate(self, resultq=None, thread_dx=None, index=None):
        if resultq is not None:
            self.wr_resultq = weakref.ref(resultq)
        if thread_dx is not None:
           self.thread_dx = thread_dx
        if index is not None:
            self.index = index
        self.activate_event.set() #start thread wait

    def shutdown(self):
        self.shut_down = True #flag the shutdown
        self.activate_event.set() #start thread in case it is sitting on event wait

    def watcher_thread(self):
        while True:
            #wait to be activated
            rslt = self.activate_event.wait(timeout=LONG_TIMEOUT)
            if self.shut_down:
                print(f"\nshutdown1 - {self.thread_dx}")
                return
            if not rslt:
                continue  #timeout go wait again
            while True:
                obj = self.wr_obj()
                if obj is None:
                    #object gone
                    return  
                try:
                    item = self.wait_function(obj, LONG_TIMEOUT) #q.peek(timeout=LONG_TIMEOUT)
                except Exception:
                    if self.shut_down:
                        print(f"\nshutdown3  - {self.thread_dx}")
                        return
                    if self.wr_resultq() is None:  #resultq is gone
                         break #wait to be acitvated  
                    continue  # retry the wait loop

                if self.shut_down:
                    print(f"\nshutdown2 - {self.thread_dx}")
                    return

                self.activate_event.clear()

                if item is not None:
                   try:
                       self.wr_resultq().put([self.thread_dx, self.index])
                   except (ReferenceError, AttributeError, TypeError):
                       pass  # resultq is gone wait to be activated
                   break #wait to be activated


# WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import weakref
import queue
import gc
from queue import Queue
import threading
import sys
from peekabooqueue import PeekabooQueue
import threading
from watcherthread import WatcherThread
import time
import socket
import select
import io
import subprocess

MIN_TIMEOUT = 1.0

class UnworthyQueueError(TypeError): pass
class NoSpinLoopsError(TypeError): pass

class ObjectHolder:
    def __init__(self, obj=None, obj_type=None):
        if obj_type is None and obj is None:
            raise ValueError("Must provide obj or obj_type")
        self.obj = obj
        self.obj_type = obj_type or type(obj)

class SocketHolder(ObjectHolder):
    def __init__(self, sock=None):
        super().__init__(obj=sock, obj_type=socket.socket)

class WatcherInTheWoods():
    def __init__(self, *args, **kwargs):
        obj = PeekabooQueue()
        self.watchlist = dict()

        self.have_list_in_args = None

    #wait routines

    #wait for event to be set
    def wait_event(self, evt, timeout):
        if evt.wait(timeout=timeout):
            return True  # You can return any sentinel value
        raise TimeoutError("event wait timed out")

    #wait for process to exit
    def wait_process(self, process, timeout):
        rslt = process.wait() #timeout=timeout) #this will raise timeout exception so I don't need to 
        return rslt

    #wait for connection or data on the socket
    def wait_socket(self, client_sock, timeout):
        #print("################socket select")
        readable, _, _ = select.select([client_sock], [], [], timeout)
        if not readable:
            raise TimeoutError("socket wait timed out")
        #print("##########socket readable")
        return True   

    #wait for input on stdin
    def wait_stdin(self, fd, timeout):
        readable, _, _ = select.select([fd], [], [], timeout)
        if not readable:
            raise TimeoutError("stdin wait timed out")
        return True   

    def wait_proc(proc, timeout):
        try:
            proc.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            return None

    def expand_args(self,args):
        self.have_list_in_args = False
        dx = 0 #start of arguments
        for arg in args:
            if isinstance(arg, list):
                self.have_list_in_args = True
                if len(arg) > 0: #don't expand empty list
                    subdx = 0
                    for litem in arg:
                        yield litem, [dx, subdx]
                        subdx += 1
                #else skip empty list
            else: #not a list
                yield arg, [dx]   #simple integer index but still has to be a list
            dx += 1
        return #done with args

    def wait_stream(self, *args, timeout=0):
        """Generator version of wait(). Yields source index each time a source is ready."""
        if timeout > 0 and timeout < MIN_TIMEOUT:
            raise NoSpinLoopsError(f"Timeout must be at least {MIN_TIMEOUT}. I developed this so that we would not have to do CPU wasting spin loops any more. "
                                    "If you need to do work while your program quietly waits for its input then make a worker thread like in the examples.")
                                   
        resultq = PeekabooQueue() #where to get results from watcher threads

        watcher_threads = []
        thread_dx = 0
        for arg, dx in self.expand_args(args):
            if arg is not None:
                wr_obj = weakref.ref(arg)
                if isinstance(arg, threading.Event):  
                    wait_func = self.wait_event
                elif isinstance(arg, socket.socket):  
                    wait_func = self.wait_socket
                elif isinstance(arg, io.TextIOWrapper):  
                    wait_func = self.wait_stdin
                elif isinstance(arg, subprocess.Popen):  
                    wait_func = self.wait_process
                elif isinstance(arg, queue.Queue):  #standard python queue not allowed...no peek()
                    raise UnworthyQueueError(f"You must use a PeekabooQueue().QInsertEvent not a horrible python base queue. Now go away or I shall taunt you a second time.")        
                else:
                    raise TypeError(f"Unknown parameter type: {type(arg)}")
                #see if we have this parameter in our watch list
                entry = self.watchlist.get(id(arg), None)
                if entry is None: #need to make a new entry for this object
                   watcher_thread = WatcherThread(wr_obj, wait_func)
                   entry = {"wr_obj": wr_obj, "wait_func": wait_func, "watcher_thread": watcher_thread}
                else: #found the entry
                    watcher_thread = entry["watcher_thread"]
                watcher_thread.activate(thread_dx = thread_dx, index = dx, resultq = resultq)    #start it listening on index "dx"
                self.watchlist[id(arg)] = entry   #update entry for this object
                watcher_threads.append(watcher_thread)
                thread_dx += 1
 
        while True:
            try:
                thread_dx, rslt = resultq.get(timeout=timeout) if timeout > 0 else resultq.get()
                if not self.have_list_in_args: #just return first element
                    rslt = rslt[0]
                yield rslt
                watcher_threads[thread_dx].activate() #reactivate this worker thread after the client had a chance to consume data
            except queue.Empty:
                yield -1
 
    def wait_next(self, *args, timeout=0):
        """Blocking wait on multiple sources. Returns the index of the activated source."""

        return next(self.wait_stream(*args, timeout=timeout), -1)
    
    def shutdown(self, dontwait=False, timeout=None):
        """
        Shutdown all active watcher threads.

        - First pass: Initiate shutdown in parallel across all watchers.
        - Second pass: Wake each thread and join (optional timeout).
        - Threads may take up to LONG_TIMEOUT to exit individually,
          so we trigger them all early to reduce total wait time.

        Returns:
            True  - if all threads shut down cleanly
            False - if any thread failed to terminate in time
        """
        tids = []

        nthreads = 0
        for id in self.watchlist:
            nthreads += 1
            entry = self.watchlist[id]
            wt = entry.get('watcher_thread')
            tid = wt.get_thread() 
            tids.append(tid)
            wt.shutdown()
        if dontwait:
            #don't wait
            return True
        if timeout is not None:
            end_time = time.time() + timeout 
        else:
            end_time = None

        # Second pass: wake and join threads (some may take LONG_TIMEOUT to exit)
        for id in self.watchlist:
            entry = self.watchlist[id]
            wt = entry.get('watcher_thread')
            wt.activate() #shutdown thread in set make sure to wake up in case sitting on wait
            tid = wt.get_thread() 
            #see how long to wait
            if end_time is None: #wait forever
                tid.join()
            else:   #need to do a timed read
                to = end_time - time.time() + 1
                if to <= 0: return False  #we already timedout
                tid.join(to)
                if tid.is_alive():
                    return False
            nthreads -= 1
            if nthreads > 0:
                print(f"{nthreads} thread{'s' if nthreads > 1 else ''} still running")
            else:
                print("all threads terminated")
        return True

# Sample code for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import queue 

"""
peekaboo_exhibitionist.py — An indecently complete demo of event-driven watcher threads.

Each example flaunts its capabilities:
- Queue watching (with flare)
- Signal detection (with style)
- File mutation voyeurism
- Process exit peep-shows
- Timer surprises at regular intervals
- Socket mingling in chat lounges

Inspired by the haunting minimalism of Siouxsie’s “Peek-a-Boo” and the algorithmic indecency of QInsertEvent.

Run like so:
    python peekaboo_exhibitionist.py drainburst

Or just:
    python peekaboo_exhibitionist.py

…if you want it to tease you with a list.
"""

from peekabooqueue import PeekabooQueue
from watcherinthewoods import WatcherInTheWoods, NoSpinLoopsError
from signalwatcher import SignalWatcher
import sys
import threading
import socket
import os
import termios, tty
import select
import time

def color(text, fg=None, bg=None, style=0):
    colors = {
        "black": 30, "red": 31, "green": 32, "yellow": 33,
        "blue": 34, "magenta": 35, "cyan": 36, "white": 37,
        "bright_red": 91, "bright_green": 92, "bright_yellow": 93,
        "bright_blue": 94, "bright_magenta": 95, "bright_cyan": 96,
        "bright_white": 97,
    }
    codes = [str(style)]
    if fg: codes.append(str(colors[fg]))
    if bg: codes.append(str(colors[bg] + 10))
    return f"\033[{';'.join(codes)}m{text}\033[0m"

def example_not_playing_nice():
    """
    Demonstrates what happens when you try to break the rules by
    asking for a sub‑1s timeout. The WatcherInTheWoods will scold you.
    """

    print("example_not_playing_nice")

    pq = PeekabooQueue()
    watcher = WatcherInTheWoods()

    print("Calling watcher.wait_stream(timeout=0.01)... brace yourself.\n")

    try:
        # This should trigger NoSpinLoopsError
        for dx in watcher.wait_stream(sys.stdin, pq, timeout=0.01):
            print("Unexpected success:", dx)
    except NoSpinLoopsError as e:
        print("Caught NoSpinLoopsError as expected:\n")
        print(e)

def example_drain_multiple_queues():
    """
    Demonstrates the most effecient way to drain multiple queues.
    """

    print("example_drain_multiple_queues")

    #let's setup a couple of queues and put some data in them
    pq1 = PeekabooQueue()
    for i in range(0,20):
        pq1.put(f"pq1: {i}")        
    pq2 = PeekabooQueue()
    for i in range(0,15):
        pq2.put(f"pq2: {i}")

    watcher = WatcherInTheWoods() #get the event watcher


    #we wait on the special QInsertEvent of the PeekabooQueue. this event is set from when data
    #is put into queue until all data is removed
    #there is some setup in the wait routines so try to use wait for effeciency
    for dx in watcher.wait_stream(pq1.QInsertEvent,pq2.QInsertEvent,timeout=5):
        if dx == 0:  #pq1
            data = pq1.get() #we know there is data available
            print(f"Drain from pq1 - {data}")
        elif dx == 1:  #pq2 
            data = pq2.get() 
            print(f"Drain from pq2 - {data}")
        else:  #timeout
            print("timeout")
            break

    print("queues empty")

def example_drain_multiple_queues_burst():
    """
    Demonstrates the most effecient way to drain multiple queues when you expect the data to come in bursts
    """

    print("example_drain_multiple_queuws_burst")

    #let's setup a couple of queues and put some data in them
    pq1 = PeekabooQueue()
    for i in range(0,20):
        pq1.put(f"pq1: {i}")        
    pq2 = PeekabooQueue()
    for i in range(0,15):
        pq2.put(f"pq2: {i}")

    watcher = WatcherInTheWoods() #get the event watcher

    #we wait on the special QInsertEvent of the PeekabooQueue. this event is set from when data
    #is put into queue until all data is removed
    #there is some setup in the wait routines so try to use wait for effeciency
    for dx in watcher.wait_stream(pq1.QInsertEvent,pq2.QInsertEvent,timeout=5):
        if dx == 0:  #pq1
            while pq1.QInsertEvent.is_set():
                data = pq1.get() #we know there is data available
                print(f"Drain from pq1 - {data}")
        elif dx == 1:  #pq2
            while pq2.QInsertEvent.is_set():
                data = pq2.get() #we know there is data available
                print(f"Drain from pq2 - {data}")
        else:       #timeout
            print("timeout")
            break

    print("queues empty")
    
def example_worker_thread(sumq, multq, resultq):
    """
    this thread accepts pairs of numbers on sumq and multq and either adds or multiples them 
    and returns the result in resultq
    """

    print("example_worker_thread")

    watcher = WatcherInTheWoods() #get the event watcher

    #wait for numbers to process from client thread
    for dx in watcher.wait_stream(sumq.QInsertEvent,multq.QInsertEvent):
        if dx == 0:  #add
            n1, n2 = sumq.get()
            if n1 is None: return
            rslt = n1 + n2
        else:  #only other valid return is 1, data available in multq
            n1, n2 = multq.get()
            rslt = n1 * n2
        resultq.put(rslt)

def example_worker_client():
    """
    Demonstrates starting a worker thread and offloading calculations to it
    this other thread example_worker_thread uses its own watcher instance to wait for multiple queue
    """

    print("example_worker_client")

    #let's setup a couple of queues to talk with worker thread
    sumq = PeekabooQueue()    #send two numbers to be added by worker
    multq = PeekabooQueue()   #send two numbers to be multiplied by worker
    resultq = PeekabooQueue()  #worker sends back result in this queue

    watcher = WatcherInTheWoods() #get the event watcher

    #now start the worker thread 
    worker_thread = threading.Thread(target=example_worker_thread, args=(sumq, multq, resultq))
    worker_thread.start()

    #we will prompt user to enter numbers to be added to multiplied and then send to worker thread
    #we will then print the result when the worker sends it back

    print("Enter expressions like '3 + 4' or '5 * 6'. Type 'exit' to quit.")

    for dx in watcher.wait_stream(sys.stdin,resultq.QInsertEvent):
        if dx == 0:  #user input on stdin
            inp = input().strip()
            if inp == "exit":
                sumq.put((None,None))
                worker_thread.join()
                return
            add = True if '+' in inp else False
            try:
                ch = "+" if add else "*"
                parts = inp.split(ch)
                if len(parts) != 2:
                   raise ValueError("Expected format: n1 +/* n2")
                n1 = int(parts[0].strip())
                n2 = int(parts[1].strip())
                if add:
                    sumq.put((n1,n2))
                else:
                    multq.put((n1,n2))
            except Exception as e:
               print("Invalid input:", e)
        else:  #only other valid return is 1, data available in resultq
            rslt = resultq.get()
            print(f"{n1} {ch} {n2} = {rslt}")


def example_chat_server():
    """
    Demonstrates a multi client chat server
    telnet into this machine on port 12345
    any user input will be sent to the client that was last seen
    """

    print("example_chat_server")

    HOST = '127.0.0.1'
    PORT = 12345

    # Create socket
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen(1)
    print(f"Listening on port {PORT}...")

    watcher = WatcherInTheWoods() #get the event watcher

    client_sockets = [] #list of connected sockets starts empty
    sockn = -1 #no client_socket yet

    while True:
        for dx, *rest in watcher.wait_stream(sys.stdin,server_socket,client_sockets):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
                if sockn >= 0:
                    client_sockets[sockn].send((input_data + '\r\n').encode())
                else:
                    print("No connected client socket.")   
            elif dx == 1:   #got an accept
                # Accept a client manually (non-blocking version)
                client_socket, addr = server_socket.accept()
                print(f"Accepted connection from {addr}")
                #client_socket.setblocking(False)
                client_sockets.append(client_socket)
                break  #have to go back and call wait_stream() again to get updated client_sockets
            else:      #must be 2 - one of the client_socks
                sockn, = rest
                client_socket = client_sockets[sockn]
                data = client_socket.recv(1024)
                if not data:
                    print("Client disconnected")
                    del client_sockets[sockn]
                    sockn = -1
                    break #go back and call wait_stream() again
                data = data.decode().strip()
                print(f"Received: {data}")
                client_socket.send(data.encode())

def example_chat_server_socket_watcher():
    """
    Demonstrates a multi client chat server
    telnet into this machine on port 12345
    any user input will be sent to the client that was last seen
    this one uses the provided SocketWatcher() class
    """
    from socketwatcher import SocketWatcher

    print("example_chat_server_socket_watcher")

    HOST = '127.0.0.1'
    PORT = 12345

    # Create socket
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen(1)
    print(f"Listening on port {PORT}...")

    watcher = WatcherInTheWoods() #get the event watcher

    client_socket_watchers = []              #list of connected socket watchers
    client_socketqs = []                     #list of connected client socket input queues
    client_socketqs_qinsertevent = []        #list of connected client socket input queues
    
    sockn = -1 #no client_socket yet

    while True:
        for dx, *rest in watcher.wait_stream(sys.stdin,server_socket, client_socketqs_qinsertevent):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
                if sockn >= 0:
                    client_socket_watchers[sockn].send((input_data + '\r\n').encode())
                else:
                    print("No connected client socket.")   
            elif dx == 1:   #got an accept
                # Accept a client manually (non-blocking version)
                client_socket, addr = server_socket.accept()
                print(f"Accepted connection from {addr}")
                #client_socket.setblocking(False)
                sockq = PeekabooQueue() #queue to get input
                sock_watcher = SocketWatcher(client_socket, sockq)
                client_socket_watchers.append(sock_watcher)
                client_socketqs.append(sockq)
                client_socketqs_qinsertevent.append(sockq.QInsertEvent)
                break  #have to go back and call wait_stream() again to get updated client_sockets
            else:      #must be 2 - one of the client_socks
                sockn, = rest
                data = client_socketqs[sockn].get()
                data = data.decode().strip()
                print(f"Received: {data}")



def example_signal_handler():
    """
    Demonstrates using the SignalHandler class to catch system signals
    while also watching other events
    """

    print("example_signal_handler")

    watcher = WatcherInTheWoods() #get the event watcher

    pq = PeekabooQueue()    #put some test data into queue
    for i in range(0,5):
        pq.put(f"pq - {i}")

    signal_queue = PeekabooQueue()                  #queue to get system event signals
    signal_watcher = SignalWatcher(signal_queue)

    print("you can try entering a ctrl-c. it will be caught and we will ignore it")
    print("enter 'exit' to exit the example\n")

    while True:
        for dx in watcher.wait_stream(sys.stdin, signal_queue.QInsertEvent, pq.QInsertEvent):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
            elif dx == 1:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame} frame={frame}")
                if signame == "SIGINT":
                    print("nope...not terminating")
            else:      #must be 2 - pq.QInsertEvent
                data = pq.get()
                print(f"Got: {data}")
 
def example_file_watcher():
    """
    Demonstrates using the SignalHandler class to catch system signals
    and FileWatcher to watch a directory for file changes
    while also watching other events
    The FileWatcher class requires the only optional python package not in base pythong - watchdog
    """
    from filewatcher import FileWatcher, FileWatcherUnavailable

    print("example_file_watcher")

    watcher = WatcherInTheWoods() #get the event watcher

    pq = PeekabooQueue()    #put some test data into queue
    for i in range(0,5):
        pq.put(f"pq - {i}")

    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    filewatcher_queue = PeekabooQueue()
    #we will setup a FileWatcher to watch the configs subdirectory under the current directory
    #if we leave off the filename parameter we will get events for all files in the directory
    #in this case we only want to watch for changes to our config.json so we specify it

    #of course if you want to watch multiple directories or files then you can instantiate multiple FileWatcher() classes
    #and give them their own PeekabooQueue
    try:
        fw = FileWatcher("configs", filewatcher_queue, filename="config.json")
    except FileWatcherUnavailable as e:
        print(e)
        return

    while True:
        for dx in watcher.wait_stream(sys.stdin, signal_queue.QInsertEvent, filewatcher_queue.QInsertEvent, pq.QInsertEvent):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
            elif dx == 1:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame} frame={frame}")
                if signame == "SIGINT":
                    print("exiting")
                    return
            elif dx == 2:   #got a file watcher event
                op, src = filewatcher_queue.get()
                print(f"Change detected: {op}: {src}")
                if op == "Created" or op == "Modified":
                    print("load updated config file")
                else: #must be a delete
                    print("well that isn't nice. Our config file is gone. load all default settings I guess")
            else:      #must be 3 - pq.QInsertEvent
                data = pq.get()
                print(f"Got: {data}")
 

def example_clean_exit():
    """
    ok I admit in these little examples I have been a little slack on cleaning up.
    the WatcherInThWoods() creates one thread for every object it is watching
    to shut down all these threads you use the watcher.shutdown(dontwait=False, timeout=0)
    it will tell all the threads to terminate and will wait for all of them to exit (unless dontwait=True)
    these threads could be on long timeout waits (for effeciency) so this shutdown could take over a minute to complete
    you can also set a timeout and if the threads are not gone by that time a False will be returned

    This example will clean up the watcher when you exit the program by entering "exit" or ctrl-c

    now I usually make the watcher when program is initialized and leave it running so I usually just exit the program and
    let the system clean up these threads.
    """

    print("example_clean_exit")

    watcher = WatcherInTheWoods() #get the event watcher

    pq = PeekabooQueue()    #put some test data into queue
    for i in range(0,5):
        pq.put(f"pq - {i}")

    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    shutting_down = False
    while not shutting_down:
        print("loop")
        for dx in watcher.wait_stream(sys.stdin, signal_queue.QInsertEvent, pq.QInsertEvent):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    shutting_down = True
                    break
            elif dx == 1:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame} frame={frame}")
                if signame == "SIGINT":
                    print("exiting")
                    shutting_down = True
                    break
            else:      #must be 2 - pq.QInsertEvent
                data = pq.get()
                print(f"Got: {data}")

    tm = time.time()
    if watcher.shutdown(dontwait=False, timeout=None or 80.0): #timeout=None means no timeout
        print("watcher shutdown")
    else:
        print("watcher shutdown timeout")
    tm = time.time() - tm
    print(f"Elapsed {tm:.2f}")

def example_calling_processes():
    """
    Demonstrates calling subprocesses and receiveing their output and sending them input
    We will execute an "ls -la" command and print its output
    We will also execute the "bc" command interactively

    you will see the output from the "ls -la" and then an "exited" line where the program got the exit code of the proces

    it will then run the bc command so try to inputs like 4+5
    when you are done with bc command enter "quit" and it will exit and then the example will exit
    """
    import subprocess
    from processwatcher import ProcessWatcher

    print("example_calling_processes")

    watcher = WatcherInTheWoods() #get the event watcher

     #let's setup a couple of queues and put some data in them
    pq1 = PeekabooQueue()
    for i in range(0,8):
        pq1.put(f"pq1: {i}")        

    #keep list of ProcessWatchers, stdout queue's and stdout queue QInsertEvents
    pws = []
    outputqs = []
    outputqs_insert_events = []
    exitcodeqs = []
    exitcodeqs_insert_events = []

    #execute "ls -la" in current directory
    outputq1 = PeekabooQueue()
    exitcodeq1 = PeekabooQueue()
    cmd1 = "ls -la"
    pw1 = ProcessWatcher(outputq1, exitcodeq1)
    pws.append(pw1)
    outputqs.append(outputq1)
    outputqs_insert_events.append(outputq1.QInsertEvent)
    exitcodeqs.append(exitcodeq1)
    exitcodeqs_insert_events.append(exitcodeq1.QInsertEvent)
    pw1.ProcessCommand(cmd1)

    #run bc interactively. send any user input to the bc command
    outputq_bc = PeekabooQueue()
    exitcodeq_bc = PeekabooQueue()
    cmd_bc = "bc"
    pw_bc = ProcessWatcher(outputq_bc, exitcodeq_bc)
    pws.append(pw_bc)
    outputqs.append(outputq_bc)
    outputqs_insert_events.append(outputq_bc.QInsertEvent)
    exitcodeqs.append(exitcodeq_bc)
    exitcodeqs_insert_events.append(exitcodeq_bc.QInsertEvent)
    pw_bc.ProcessCommand(cmd_bc)

    quit = False
    while not quit:
        for dx, *rest in watcher.wait_stream(sys.stdin, pq1.QInsertEvent, outputqs_insert_events, 
                                             exitcodeqs_insert_events, timeout=300):
            if dx == 0: #stdin
                inp = input().strip()
                if inp == "exit": return
                #send to bc command in bytes
                pw_bc.write((inp + '\n').encode())
            elif dx == 1:   #pq1
                data = pq1.get() #we know there is data available
                print(f"Drain from pq1 - {data}")              
            elif dx == 2: #output from one of the processes
                procn, = rest
                data = outputqs[procn].get().decode()
                print(data, end="")
            elif dx == 3: #exitcode from one of the processes
                procn, = rest
                exitcode = exitcodeqs[procn].get() 
                print(f"{procn} exited {exitcode}")
                if procn == 1: #bc exited, lets quit
                    print("bc exited")
                    quit = True
                    break
            elif dx == -1:
                print("timeout")
                quit = True
                break
 
    print("Done")
    return

def example_calling_shell():
    """
    Demonstrates calling a bash shell interactively.

    User input on stdin will be send to the shell, shell output will be sent to stdout
    """
    import subprocess
    from shellwatcher import ShellWatcher

    print("example_calling_shell")

    watcher = WatcherInTheWoods() #get the event watcher

    #watch and trap ctrl-d for eof
    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    #run bash interactively. send any user input to the bc command
    outputq_shell = PeekabooQueue()
    exitcodeq_shell = PeekabooQueue()

    #ShellWatcher will create a shell
    pw_shell = ShellWatcher(outputq_shell, exitcodeq_shell)

    quit = False
    in_command = False
    while not quit:
        for dx in watcher.wait_stream(sys.stdin, outputq_shell.QInsertEvent, exitcodeq_shell.QInsertEvent, signal_queue.QInsertEvent, timeout=300):
            if dx == 0: #stdin
                try:
                    inp = input()
                except EOFError:
                   if in_command: #send ctrl-d to running shell program
                       pw_shell.write(b'\x04') #ctrl-d character
                   else: #just do a new prompt
                       pw_shell.ProcessCommand(" ") 
                   continue #ignore it
                if inp.startswith("exit"): return
                if in_command:
                    pw_shell.write((inp + "\n").encode())
                else:
                    in_command = True
                    pw_shell.ProcessCommand(inp)
            elif dx == 1: #output from bash
                while outputq_shell.QInsertEvent.is_set():
                    data = outputq_shell.get().decode()
                    print(data, end="", flush=True)
            elif dx == 2: #command exited
                exitcode = exitcodeq_shell.get()
                in_command = False
                #command exited exitcode
            elif dx == 4:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame}")
                if signame == "SIGINT":
                    print("exiting")
                    return
            elif dx == -1:
                print("timeout")
                quit = True
                break
 
    print("Shutting down")
    watcher.shutdown()
    print("Done")
    return

def example_calling_shell_batch():
    """
    Demonstrates calling a bash shell and sends it one or more batch commands one after the other

    User input on stdin will be send to the shell, shell output will be sent to stdout
    """
    import subprocess
    from shellwatcher import ShellWatcher

    print("example_calling_shell_batch")

    watcher = WatcherInTheWoods() #get the event watcher

    #watch and trap ctrl-d for eof
    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    #run bash interactively. send any user input to the bc command
    outputq_shell = PeekabooQueue()
    exitcodeq_shell = PeekabooQueue()

    #ShellWatcher will create a shell
    pw_shell = ShellWatcher(outputq_shell, exitcodeq_shell)

    #here is a list of commands for us to execute. once these are done we will keep shell open interactively
    cmds_list = "pwd|ls -la|bc|date"
    cmds = cmds_list.split('|')
    cmdsQueue = PeekabooQueue()
    for cmd in cmds:
        cmdsQueue.put(cmd)
    current_cmd = None        #cmd we are executing

    quit = False
    in_command = False
    
    while not quit:
        #now normally I don't like short timeouts but in this case i use a timeout of 1 second
        #this is to drain off the rest of a commands output before executing the next command
        #otherwise the exit code handling will get confused
        for dx in watcher.wait_stream(sys.stdin, outputq_shell.QInsertEvent, exitcodeq_shell.QInsertEvent, signal_queue.QInsertEvent, timeout=1):
            if dx == 0: #stdin
                try:
                    inp = input()
                except EOFError:
                   if in_command: #send ctrl-d to running shell program
                       pw_shell.write(b'\x04') #ctrl-d character
                   else: #just do a new prompt
                       pw_shell.ProcessCommand(" ") 
                   continue #ignore it
                if inp.startswith("exit"): return
                if in_command:
                     pw_shell.write((inp + "\n").encode())
                else:
                    in_command = True
                    pw_shell.ProcessCommand(inp)
            elif dx == 1: #output from shell
                while outputq_shell.QInsertEvent.is_set():
                    data = outputq_shell.get().decode()
                    print(data, end="", flush=True)
            elif dx == 2: #command exited
                exitcode = exitcodeq_shell.get()
                current_cmd = None
                in_command = False
            elif dx == 4:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame}")
                if signame == "SIGINT":
                    print("exiting")
                    return
            elif dx == -1:       #timeout
                if in_command: continue
                if cmdsQueue.QInsertEvent.is_set(): #have another command
                    current_cmd = cmdsQueue.get()
                    in_command = True
                    pw_shell.ProcessCommand(current_cmd)
                else:
                    current_cmd = None #all done
                    in_command = False
                break
 
    print("Done")
    return

def example_time_watcher():
    """
    Demonstrates using the TimeWatcher class to catch timer
    events. the TimeWatcher() supports one shot and repeat 
    timer message
    """
    from timewatcher import TimeWatcher

    print("example_time_watcher")

    watcher = WatcherInTheWoods() #get the event watcher

    pq = PeekabooQueue()    #put some test data into queue
    for i in range(0,5):
        pq.put(f"pq - {i}")

    #we will get a single timer event after 15 seconds
    one_shot_timer_queue = PeekabooQueue()
    one_shot_time_watcher = TimeWatcher(one_shot_timer_queue, oneshot=15)
 
    #we will get repeating timer events every 10 seconds
    tick_timer_queue = PeekabooQueue()
    tick_time_watcher = TimeWatcher(tick_timer_queue, tick=10)

    while True:
        for dx in watcher.wait_stream(sys.stdin, one_shot_timer_queue.QInsertEvent, tick_timer_queue.QInsertEvent, pq.QInsertEvent):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
            elif dx == 1:   #got a one shot timer signal
                (timer_type, timer_delay) = one_shot_timer_queue.get()
                print(f"type={timer_type} delay={timer_delay}")
            elif dx == 2:   #got a tick timer signal
                (timer_type, timer_delay) = tick_timer_queue.get()
                print(f"type={timer_type} delay={timer_delay}")
            else:      #must be 3 - pq.QInsertEvent
                data = pq.get()
                print(f"Got: {data}")
 
def example_udp_watcher():
    from udpwatcher import UDPWatcher

    """
    Demonstrates using the UDPWatcher class to communicate with other UDPWatchers on other hosts
    This host will forward the UDP message to each of these gateway hosts listed. 
    When one of those hosts receives the message it will check the destination host. if it is this host
    the message will be delivered to that client otherwise it will add its ip and forward to its gateways
    One the destination host receives the message it will have a bread crumb trail of ip addresses back to the
    originator of the message.
    this allows you to make a simple self headling UDP mesh network with message keys that is self healing on a message
    by message basis.
    the keys allow you to route the messages to different processors in your client.

    A couple of implementation points. A host ip of 255.255.255.255 can be specified to route your message to all nodes
    in the mesh.
    Also to help prevent looping, each node checks the return breadcrumb list for its own ip and will not forward messages
    it has already seen. Those duplicate messages are discarded. In addition each UDPWatcher will take itself out 
    of the its gateway list so it won't try to forward messages to itself.
    
    Edit this example and put host <host 1> and <host2> in your gateway hosts parameters. then run the example on 
    <host 1> and <host 2> simultaneously. you can then enter messages on the terminal on one host to send to the 
    other host using the destination host name/ip and the key of your choosing.
    """

    print("example_udp_watcher")

    watcher = WatcherInTheWoods() #get the event watcher

    messageoutq = PeekabooQueue()    #put some test data into queue

    #listen on port 5000 on any interface
    hostname=socket.gethostname()
    hostname=hostname + ".local"
    #pass your local host name and a list of gateway hosts for sending UDP packets
    udpwatcher = UDPWatcher(messageoutq,hostname=hostname,gateway_hosts=['macbook.local',
                                                                         'ubun1.local',
                                                                         'ubun2.local'])

    peerqs = []
    peerqs_insert_events = []

    key = None
    host = None

    print("to send a message to a peer running the UDPWatcher enter a command fo the form")
    print("<host>:<key>:<data>")
    print("use 255.255.255.255 for <host> to broadcast to all nodes")
    while True:
        for dx, *rest in watcher.wait_stream(sys.stdin, messageoutq.QInsertEvent, peerqs_insert_events):
            if dx == 0:  #user input on stdin
                input_data = input() #sys.stdin.readline().strip()
                print(f"You entered: {input_data}")
                if input_data.startswith("exit"):
                    return
                parts = input_data.split(':')
                if len(parts) != 3:
                    print("enter <host>:<key>:<data>")
                    continue
                host = parts[0]
                key = parts[1]
                data = parts[2]
                udpwatcher.send_to_host_key(host,key,data)
            elif dx == 1:   
                print("got new traffic") 
                key, host, peer_queue = messageoutq.get()
                #we now have a peer queue connected to the given host/key pair
                print(f"from {host} for {key}")
                peerqs.append(peer_queue)
                peerqs_insert_events.append(peer_queue.QInsertEvent)
                break   #go back to pick up new peer queue
            elif dx == 2:
                subdx, = rest
                print(f"data from peer queue subdx={subdx}")
                data = peerqs[subdx].get()
                print(f"data={data}")
                #now we could echo it back upper case but if we are talking to another instance of this
                #example we would get an infinite sequence of messages echoed back and forth..
                #trust me I tried it 😀
                if False:      
                    src_path = peerqs[subdx].src_path
                    print(f"before respond src_path={src_path}")
                    data = data.upper()
                    udpwatcher.respond(peerqs[subdx], data, key="anewkey")
 
def example_calling_docker():
    """
    Demonstrates calling a bash shell and running interactive programs inside a docker container from outside
    """
    import subprocess
    from dockerwatcher import DockerWatcher

    print("example_calling_docker")

    watcher = WatcherInTheWoods() #get the event watcher

    #watch and trap ctrl-d for eof
    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    #run docker shell interactively. 
    outputq_docker = PeekabooQueue()
    exitcodeq_docker = PeekabooQueue()
    #put the name of your docker container here
    docker_watcher = DockerWatcher("peekaboo-dev",outputq_docker, exitcodeq_docker)

    quit = False
    in_command = False
    while not quit:
        for dx in watcher.wait_stream(sys.stdin, outputq_docker.QInsertEvent, exitcodeq_docker.QInsertEvent, signal_queue.QInsertEvent, timeout=300):
            if dx == 0: #stdin
                try:
                    inp = input()
                except EOFError:
                   if in_command: #send ctrl-d to running shell program
                       docker_watcher.write(b'\x04') #ctrl-d character
                   else: #just do a new prompt
                       docker_watcher.ProcessCommand(" ") 
                   continue #ignore it
                if inp.startswith("exit"): return
                if in_command:
                    docker_watcher.write((inp + "\n").encode())
                else:
                    in_command = True
                    docker_watcher.ProcessCommand(inp)
            elif dx == 1: #output from bash
                while outputq_docker.QInsertEvent.is_set():
                    data = outputq_docker.get().decode()
                    print(data, end="",flush=True)
            elif dx == 2: #command exited
                exitcode = exitcodeq_docker.get()
                in_command = False
                #print("client exited")
                #command exited exitcode
            elif dx == 4:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame}")
                if signame == "SIGINT":
                    print("exiting")
                    return
            elif dx == -1:
                print("timeout")
                quit = True
                break
 
    print("Shutting down")
    watcher.shutdown()
    print("Done")
    return

def example_ble_watcher():
    """
    Demonstrates calling a ble device
    """
    import subprocess
    from blewatcher import BLEWatcher
    import struct

    print("example_ble_watcher")

    watcher = WatcherInTheWoods() #get the event watcher

    #watch and trap ctrl-d for eof
    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    outputq = PeekabooQueue()

    #name of the BLE device you want to connect to
    #it will connect and look for a characteristic with the following attributes to communicate with
    #   'notify','write','write-without-response' 
    name="CAN Bridge"
 
    ble_watcher = BLEWatcher(name,outputq)

    done = False
    while not done:
        for dx in watcher.wait_stream(sys.stdin, outputq.QInsertEvent, signal_queue.QInsertEvent, timeout=30):
            if dx == 0: #stdin
                try:
                    inp = input()
                except EOFError:
                    continue #ignore it
                print(f"inp={inp}")
                if inp.startswith("exit"): 
                    done = True
                    break
                ble_watcher.write(inp.encode())
            elif dx == 1: #output from ble characteristic
                while outputq.QInsertEvent.is_set():
                    data = outputq.get()
                    print(f"data={data.hex()}")                  
            elif dx == 2:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame}")
                if signame == "SIGINT":
                    print("exiting")
                    done = True
                    break
            elif dx == -1:
                print("timeout")
                done = True
                break
 
    print("Done")
    return

def example_can_watcher():
    """
    Demonstrates calling a ble device that is providing access to a CAN bus
    if you don't know what a CAN bus is then this example is not useful for you so go to next one...
   
    The ble device you are connecting to will need to send and receive the CAN frames as
    defined in this packed "C" structure
    PACKED_STRUCT({
        uint16_t id;
        uint8_t  dlc;
        uint8_t  data[8];
    }) can_message_t;

    the number of bytes your ble device sends should equal the dlc member and must be 0 to 8 bytes
    """
    import subprocess
    from canwatcher import CANWatcher
    import struct

    print("example_can_watcher")

    watcher = WatcherInTheWoods() #get the event watcher

    #watch and trap ctrl-d for eof
    signal_queue = PeekabooQueue()
    signal_watcher = SignalWatcher(signal_queue)

    outputq = PeekabooQueue()

    #name of the BLE device you want to connect to
    #it will connect and look for a characteristic with the following attributes to communicate with
    #   'notify','write','write-without-response' 
    name="CAN Bridge"
 
    #ok the CANWatcher derives the BLEWatcher and adds a CAN bus message on the raw data consisting of a 
    #CAN id, dlc and 0-8 data bytes
    can_watcher = CANWatcher(name,outputq)

    done = False
    while not done:
        for dx in watcher.wait_stream(sys.stdin, outputq.QInsertEvent, signal_queue.QInsertEvent, timeout=30):
            if dx == 0: #stdin
                try:
                    inp = input()
                except EOFError:
                    continue #ignore it
                print(f"inp={inp}")
                if inp.startswith("exit"): 
                    done = True
                    break
                if len(inp) > 8:        #CAN message can't be longer than 8 bytes
                    inp = inp[:8]
                can_watcher.send(0x101, inp.encode())       #send to CAN id 0x101
            elif dx == 1: #output from ble characteristic
                while outputq.QInsertEvent.is_set():
                    can_id, dlc, data = can_watcher.recv()
                    print(f"CAN id={can_id:03x} dlc={dlc} data={data.hex()}")                  
            elif dx == 2:   #got a signal
                signum, signame, frame = signal_queue.get()
                print(f"signum={signum} name={signame}")
                if signame == "SIGINT":
                    print("exiting")
                    done = True
                    break
            elif dx == -1:
                print("timeout")
                done = True
                break
 
    print("Done")
    return

def example_simple_no_watcher():
    """
    Demonstrates the most effecient way to drain a queue.
    This example just uses the functoinality of the PeekabooQueue and doesn't use a WatcherInTheWoods instance
    """

    print("example_simple_no_watcher")

    #let's setup a queue and put some data in it
    pq = PeekabooQueue()
    for i in range(0,20):
        pq.put(f"pq1: {i}")       

    pq.QInsertEvent.wait()             #wait until we get something in the queue (of course already do for this example) 
    print("now drain all existing queue data")
    while pq.QInsertEvent.is_set():     #will be true until queue is empty
        entry = pq.get()
        print(entry)

    print("queue empty")    


if __name__ == "__main__":
    examples = {
        "ble": example_ble_watcher,                             #tested
        "can": example_can_watcher,                             #tested
        "chat": example_chat_server,                            #tested
        "chatsw": example_chat_server_socket_watcher,           #tested
        "docker": example_calling_docker,                       #tested
        "drain": example_drain_multiple_queues,                 #tested
        "drainburst": example_drain_multiple_queues_burst,      #tested
        "exit": example_clean_exit,                             #tested
        "filewatcher": example_file_watcher,                    #tested
        "naughty": example_not_playing_nice,                    #tested
        "signal": example_signal_handler,                       #tested
        "process": example_calling_processes,                   #tested
        "shell": example_calling_shell,                         #tested
        "shell_batch": example_calling_shell_batch,             #tested
        "simple": example_simple_no_watcher,                    #tested
        "time": example_time_watcher,                           #tested                      
        "udp": example_udp_watcher,                             #tested
        "worker": example_worker_client,                        #tested
    }

    if len(sys.argv) != 2:
        print("You must specify an example to run from this list")
        add_comma = False
        for example in examples:
            if add_comma: 
                print(",",end="")
            else:
                add_comma = True
            print(example,end="")
        print("\n")
    else:
        choice = sys.argv[1]
        proc = None
        for example in examples:
            if choice == example:
                proc = examples[example]
                break
        if proc is None:
            print(f"{choice} is not a valid example name")
        else:
            proc()

  
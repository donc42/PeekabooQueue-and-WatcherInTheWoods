# ShellWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import weakref
import threading
import subprocess
import select
import re
import os, pty
import time
import tempfile
import sys
import shlex
import queue
import json

import logging
import atexit

logging.basicConfig(
    filename='shellwatcher.log',  # or any path inside the container
    level=logging.DEBUG,
    format='[%(asctime)s] %(levelname)s: %(message)s',
)

# Define atexit handler
def flush_logs():
    for handler in logging.getLogger().handlers:
        handler.flush()
        # handler.close()  # Optional: close the file if you're done
    logging.shutdown()  # Also good practice

atexit.register(flush_logs)

peekaboo_done = "__PEEKABOO_DONE__ "

peekabo_echo_command = f"; echo {peekaboo_done} $?"

#execute a shell, execute command and feed output back into queue. 
class ShellWatcher:
    def __init__(self, outputq, exitcodeq):
        self.wr_outputq = weakref.ref(outputq)
        self.wr_exitcodeq = weakref.ref(exitcodeq)
        self.cmd = None
        self.last_cmd_internally_generated = None

        self.exit_code = -1

        self.watch_for_peekabo_echo_command = False
        self.watch_for_peekaboo_done = False

        self.process_stdout = None
        self.process_stdin = None
        self.process_stderr = None

        self.writeq = queue.Queue() #for sending data to shell
        #print(f"init q {self.writeq}")
        self.commandq = queue.Queue() #for sending commands to shell

        self.master_fd, self.slave_fd = pty.openpty()
        os.set_blocking(self.master_fd, False) #non blocking mode

        self.thread = threading.Thread(target=self.process_thread, daemon=True)
        self.thread.start()

    #cmd to execute in string format
    def ProcessCommand(self, cmd, internal_command=False):
        #print(f"sw process cmd={cmd}")
        self.last_cmd_internally_generated = internal_command
        self.cmd = cmd.rstrip() + peekabo_echo_command + "\n"
        self.watch_for_peekabo_echo_command = True
        self.watch_for_peekaboo_done = False
        self.write(self.cmd.encode()) #commandq.put(self.cmd)
     
    #write in byte format
    def write(self, data):
        #print(f"[WRITEQ.PUT] id(self)={id(self)} writeq id={id(self.writeq)}",flush=True)

        #print(f"put into q {self.writeq} {data}",flush=True)
        self.writeq.put(data)

    #check str[dx] to see if it matches
    #returns None if doesn't match
    #0 if full match
    #>0 new match dx
    def check_match(self, ch, str, dx):
        ch = ch.decode()
        if ch == str[dx]:
            dx += 1
            if dx == len(str):   #full match
                return 0
            else:
                return dx
        else:
            return None

    def process_thread(self):

        shell = os.environ.get("SHELL", "/bin/sh")

        env = os.environ.copy()

        args = [shell]
        if "zsh" in shell:
            args += ['-i', '--no-rcs', '--no-globalrcs']
            zdotdir = tempfile.mkdtemp()
            env.update({
                "ZDOTDIR": zdotdir,    # zsh will not find any rc files
                "HISTFILE": "/dev/null",   # no history session restore
                "SAVEHIST": "0",
                "HISTSIZE": "0",
            })
        elif "bash" in shell:
           args += ['-i', '--noprofile', '--norc']

        #program="print(1)"
        #args = ["python","-c",program]
        #print(' '.join(shlex.quote(arg) for arg in args))

        self.process = subprocess.Popen(args, stdin=self.slave_fd, stdout=self.slave_fd, stderr=self.slave_fd, 
                                        env=env, shell=True) 
 
        #print(f"ShellWatcher PID: {self.process.pid}")
        #print(f"Return code (initial): {self.process.poll()}")

        #start thread to write to shell
        self.thread = threading.Thread(target=self.process_thread_write, daemon=True)
        self.thread.start()

        #we need to look for 2 special patterns. 
        #peekaboo_done = "__PEEKABOO_DONE__"
        #and
        #peekabo_echo_command = f"; echo {peekaboo_done} $?"

        debug = False

        byte_chars = []
        peekaboo_echo_command_dx = 0
        peekaboo_done_dx = 0
        self.exit_code = None
        while True:
            ready, _, _ = select.select([self.master_fd], [], [], 0.1)
            if not ready:
                line = b''.join(byte_chars)
                if len(line) > 0:
                    self.wr_outputq().put(line)
                byte_chars = []
                peekaboo_done_dx = 0
                peekaboo_echo_command_dx = 0
                if self.exit_code is not None: #now we can send exit code
                    self.wr_exitcodeq().put(self.exit_code)
                    self.exit_code = None
                    in_command = False
                continue

            ch = os.read(self.master_fd,1)
            byte_chars.append(ch)
            if self.watch_for_peekabo_echo_command:
                peekaboo_echo_command_dx = self.check_match(ch,peekabo_echo_command,peekaboo_echo_command_dx)
                #print(f"match={peekaboo_echo_command_dx}",flush=True)
                if peekaboo_echo_command_dx == 0:   #found it
                    line = b''.join(byte_chars[0:-len(peekabo_echo_command)]) #take out echo
                    #debug = True
                    if len(line) > 0:
                       self.wr_outputq().put(line)  #dump what we have
                    self.wr_outputq().put(b'\n')
                    byte_chars = []
                    peekaboo_done_dx = 0
                    self.watch_for_peekabo_echo_command = False #stop watching for echo and watch for done
                    self.watch_for_peekaboo_done = True
                    while True:     #eat up to '\n'
                        ready, _, _ = select.select([self.master_fd], [], [], 0.1)
                        if ready:
                            ch = os.read(self.master_fd, 1)
                            if ch == b'\n':
                                break
                        else:
                            break
                    continue
            else:
                peekaboo_echo_command_dx = None

            if self.watch_for_peekaboo_done:
                peekaboo_done_dx = self.check_match(ch,peekaboo_done,peekaboo_done_dx)
                if peekaboo_done_dx == 0: #we have an exit
                    #print("found exit",flush=True)
                    line = b''.join(byte_chars[0:-len(peekaboo_done)]) #take out done up to now
                    if len(line) > 0:
                        self.wr_outputq().put(line)  #dump what we have
                    byte_chars = []
                    peekaboo_echo_command_dx = 0
                    #now get exit code and the '\n'
                    while True:
                        ready, _, _ = select.select([self.master_fd], [], [], 0.1)
                        if ready:
                            ch = os.read(self.master_fd, 1)
                            #print(f"*************exit processing ch={ch}",flush=True)
                            if ch == b'\n':
                                exit_code_string = b''.join(byte_chars).decode()
                                byte_chars = []
                                break
                            else:
                               byte_chars.append(ch)
                    #print(f"%%%%%%%%%%%%%%%%exit_code_string={exit_code_string}",flush=True)
                    self.exit_code = int(exit_code_string)
                    peekaboo_echo_command_dx = 0
                    peekaboo_done_dx = 0
                    self.watch_for_peekaboo_done = False #don't watch for either until next command
                    #debug = True
                    continue
            else:
                peekaboo_done_dx = None

            if peekaboo_echo_command_dx is None and peekaboo_done_dx is None: #no pending match dump it
                line = b''.join(byte_chars)
                if len(line) > 0:
                    self.wr_outputq().put(line)
                byte_chars = []
                peekaboo_done_dx = 0
                peekaboo_echo_command_dx = 0
                continue

            #start looking at beginning next time
            if peekaboo_done_dx is None:
                peekaboo_done_dx = 0
            if peekaboo_echo_command_dx is None:
                peekaboo_echo_command_dx = 0    
    
    #thread to write to master_fd
    def process_thread_write(self):
        #("starting process thread write",flush=True) 
        #print(f"[THREAD START] id(self)={id(self)} writeq id={id(self.writeq)}",flush=True)

        while True:
            #print(f"starting queue wait {self.writeq}",flush=True)
            try:
               data = self.writeq.get()
            except queue.Empty:
                #print("No item available in the queue within the timeout period.")
                sys.exit(10)
            #print(f"writeq have data for master fd write {data}",flush=True)
            if len(data) == 0:
                continue
            try:
                n = os.write(self.master_fd, data)
            except BlockingIOError:
                # retry later or requeue
                self.writeq.put(data)

#see if we are running as a remote server (propbably in a docker container)
if __name__ == "__main__":
    import base64
    import socket

    outputq = queue.Queue()
    exitcodeq = queue.Queue()
    input_q = queue.Queue()
 
    server_socket = socket.socket()
 
    in_command = False

    def process_outputq():
        while True:
            byte_data = outputq.get()
            string_data = byte_data.decode()
            #print(byte_data.decode(),end="",flush=True)
            encoded_data = base64.b64encode(byte_data)   #convert bytes to base64 bytes
            base64_string = encoded_data.decode('ascii') #Convert the Base64 bytes to a string
            cmd_message = {"cmd":"stdout", "payload": base64_string}
            cmd_message = json.dumps(cmd_message)
            cmd_message = cmd_message.encode() + b'\n'
            n=server_socket.send(cmd_message)
     
    def process_exitcodeq():
        global in_command

        while True:
            exitcode = exitcodeq.get()
            cmd_message = {"cmd":"exitcode", "payload": exitcode}
            cmd_message = json.dumps(cmd_message)
            cmd_message = cmd_message.encode() + b'\n'
            n=server_socket.send(cmd_message)
            in_command = False

    def process_inputq():
        byte_chars = []
        while True:
            ch = server_socket.recv(1)
            if len(ch) != 1:
                logging.error("socket read error")
                sys.exit(0)
            byte_chars.append(ch)
            if ch == b'\n':
                line = b''.join(byte_chars)
                input_q.put(line.decode())  
                byte_chars = []

    #first connect back to client
    
    try:
        server_socket.connect(('host.docker.internal', 43210))
    except Exception as e:
        logging.error(f"error connecting to server socket {e}")
        sys.exit(0)

    #we must be in container if we can connect to host.docker.internal so delete our file
    os.remove(__file__)

    sw = ShellWatcher(outputq, exitcodeq)
 
    #now start threads to get input from the two queues
    outputq_thread = threading.Thread(target=process_outputq, daemon=True).start()
    exitcode_thread = threading.Thread(target=process_exitcodeq, daemon=True).start()
    input_thread =  threading.Thread(target=process_inputq, daemon=True).start()
 
    in_command = False
    while True:
        #print("wait for input")
        inp = input_q.get()
        if inp[0] == '{':
           cmd_message = json.loads(inp)
           cmd = cmd_message.get("cmd")
           payload = cmd_message.get("payload")  
           decoded_payload = base64.b64decode(payload)
           if cmd == "exec":
               decoded_string = decoded_payload.decode('utf-8')
               sw.ProcessCommand(decoded_string)
           else:
               sw.write(payload)
        else:
            decoded_payload = inp.encode()
            if in_command:
                sw.write(decoded_payload)
            else:
                decoded_string = decoded_payload.decode('utf-8')
                sw.ProcessCommand(decoded_string)
                in_command = True


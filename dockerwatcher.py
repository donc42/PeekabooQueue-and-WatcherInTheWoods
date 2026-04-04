# DockerWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

from peekabooqueue import PeekabooQueue, peekaboo_done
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
import base64
import json

import logging
import atexit

import socket

logging.basicConfig(
    filename='dockerwatcher.log',  # or any path inside the container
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
class DockerWatcher:
    def __init__(self, docker_container, outputq, exitcodeq):
        self.docker_container = docker_container
        self.wr_outputq = weakref.ref(outputq)
        self.wr_exitcodeq = weakref.ref(exitcodeq)
        self.cmd = None
        self.last_cmd_internally_generated = None

        self.exit_code = -1

        self.process_stdout = None
        self.process_stdin = None
        self.process_stderr = None

        self.writeq = PeekabooQueue() #for sending data to shell
        self.commandq = PeekabooQueue() #for sending commands to shell

        self.container_socket = socket.socket()
        self.container_socket.bind(('localhost', 43210))
        self.container_socket.listen(1)
        logging.info("Waiting for shellwatcher...")

        self.thread = threading.Thread(target=self.process_thread, daemon=True)
        self.thread.start()

    #cmd to execute in string format
    def ProcessCommand(self, cmd, internal_command=False):
        self.last_cmd_internally_generated = internal_command
        self.cmd = cmd + "\n" #+ peekabo_echo_command + "\n"
        self.writeq.put(("exec",self.cmd.encode())) #commandq.put(self.cmd)
     
    #write in byte format
    def write(self, data):
        self.writeq.put(("data",data))

    def copy_shellwatcher_to_docker_container(self):

        # Copy the bootstrap file into the container
        result = subprocess.run(
            ["docker", "cp", "shellwatcher.py", f"{self.docker_container}:/shellwatcher.py"]
        )

        if result.returncode != 0:
            raise RuntimeError(f"docker cp failed to {self.docker_container}")
        
        logging.info(f"shellwatcher cp to {self.docker_container} done")

    def process_thread(self):

        self.copy_shellwatcher_to_docker_container()

        # Create a pseudo-terminal pair
        self.master_fd, self.slave_fd = os.openpty()
        os.set_blocking(self.master_fd, False) #non blocking mode

        #args = ['python','-docker_bootstrap.py']
        args = ['docker','exec','-it',self.docker_container,
                'python3','/shellwatcher.py']

        logging.info(args)

        self.process = subprocess.Popen(args,
                          stdin=self.slave_fd,
                          stdout=self.slave_fd,
                          stderr=self.slave_fd
        )

        readable, _, _ = select.select([self.container_socket], [], [], 10.0)
        if not readable:
            raise TimeoutError("socket from container wait timed out")
        self.container_socket, addr = self.container_socket.accept()
        logging.info(f"accept conn={self.container_socket} addr={addr}")


        #start thread to read write to shell
        self.thread = threading.Thread(target=self.process_thread_write,daemon=True)
        self.thread.start()

        while True:
            #get a line
            byte_chars = []
            while True:
                ch = self.container_socket.recv(1)
                if len(ch) != 1:
                    logging.error("container socket exited")
                    return
                logging.info(f"read {ch}")
                if ch == b'\n':
                    break            
                byte_chars.append(ch)
            line = b''.join(byte_chars).decode().strip()
            if len(line) == 0:
                continue
            logging.info(f"line={line}<- len={len(line)}")
            cmd_message = json.loads(line)
            logging.info(f"cmd_message={cmd_message}")
            if cmd_message.get("cmd") == "exitcode": #exit code message
                exitcode = cmd_message.get("payload")
                self.wr_exitcodeq().put(exitcode)
            else: #normal data
                payload_base64 = cmd_message.get("payload")
                payload = base64.b64decode(payload_base64)
                #print(f"payload={payload} type={type(payload)}")
                #print(f"payload={payload.decode()}",flush=True)
                logging.info(f"payload into q={payload}")
                self.wr_outputq().put(payload)
    
    #thread to write to master_fd
    def process_thread_write(self):
        while True:
            cmd, byte_data = self.writeq.get()
            if len(byte_data) == 0:
                continue
            #print(f"write cmd={cmd} byte data={byte_data}")
            encoded_data = base64.b64encode(byte_data)   #convert bytes to base64 bytes
            base64_string = encoded_data.decode('ascii') #Convert the Base64 bytes to a string
            #print(f"encoded string={base64_string}")
            cmd_message = {"cmd": cmd, "payload": base64_string}
            #print(f"cmd_message={cmd_message}")
            cmd_message = json.dumps(cmd_message).encode()
            cmd_message = cmd_message + b'\n'
            n = self.container_socket.send(cmd_message)

"""
conn, addr = s.accept()
print("Connected from", addr)

# Now exchange messages however you want
"""

  
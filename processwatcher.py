# ProcessWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

from peekabooqueue import PeekabooQueue, peekaboo_done
import weakref
import threading
import subprocess
import select
import os, pty
import re
import logging
import atexit
import termios
import tty

logging.basicConfig(
    #filename='processwatcher.log',  # or any path inside the container
    level=logging.CRITICAL, #DEBUG, 
    format='[%(asctime)s] %(levelname)s: %(message)s',
)

# Define atexit handler
def flush_logs():
    for handler in logging.getLogger().handlers:
        handler.flush()
        # handler.close()  # Optional: close the file if you're done
    logging.shutdown()  # Also good practice

#turn off log file creation  atexit.register(flush_logs)


#execute a command and feed output back into the appropriate queue. 
class ProcessWatcher:
    def __init__(self, outputq, exitcodeq, echo=True):
        self.wr_outputq = weakref.ref(outputq)
        self.wr_exitcodeq = weakref.ref(exitcodeq)
        self.cmd = None

        self.echo = echo

        self.exit_code = None

        self.master_fd = None
        self.slave_fd = None

    def ProcessCommand(self, cmd):
        self.cmd = cmd
        self.thread = threading.Thread(target=self.process_thread, daemon=True)
        self.thread.start()
     
    #data is in byte format not string
    def write(self, data):
        os.write(self.master_fd, data)

    def process_thread(self):

        self.master_fd, self.slave_fd = pty.openpty()

        if not self.echo:
            logging.info("turn off echo")
            # Before spawning subprocess, configure the slave fd to no-echo
            old_settings = termios.tcgetattr(self.slave_fd)
            new_settings = termios.tcgetattr(self.slave_fd)
            new_settings[3] = new_settings[3] & ~termios.ECHO  # disable echo
            termios.tcsetattr(self.slave_fd, termios.TCSADRAIN, new_settings)

        self.cmd = f"{self.cmd}; echo {peekaboo_done}\n";
        print(self.cmd)
        #try:
        self.process = subprocess.Popen(self.cmd, stdin=self.slave_fd, stdout=self.slave_fd, stderr=self.slave_fd, 
                                                universal_newlines=True, shell=True)
        #except:
        #    self.exit_code = -1
        #    self.wr_exitcodeq().put(self.exit_code)
            
        while True:
            data = os.read(self.master_fd, 1024)
            string_data = data.decode('utf-8')
            logging.info(f"got {string_data}")
            #print("data:", string_data)
            if peekaboo_done in string_data:
                match = re.search(r'\d+', string_data)
                self.exit_code = int(match.group()) if match else -1
                self.wr_exitcodeq().put(self.exit_code)

                os.close(self.master_fd)
                os.close(self.slave_fd)
                self.process.wait()
                return
            
            logging.info(f"return {data}")
            self.wr_outputq().put(data)
    
  
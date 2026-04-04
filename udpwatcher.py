# UDPWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import threading
import types
from collections import deque
from heapq import heappush, heappop
from time import monotonic as time
import queue
import weakref
from peekabooqueue import PeekabooQueue
import socket
import json
#from camnet.utils import get_host_name

class ShutDown(Exception): pass
class Empty(Exception): pass


class UDPQueue(PeekabooQueue):
    def __init__(self, key=None, from_host=None, src_path=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.key = key
        self.from_host = from_host
        self.src_path = src_path

    def get_key(self):
        return self.key
    
    def set_key(self, key):
        self.key = key

    def get_from_host(self):
        return self.from_host
    
    def get_src_path(self):
        return self.src_path

    def set_src_path(self, src_path):
        self.src_path = src_path

#handles udp messages
class UDPWatcher:
    def __init__(self, outputq, hostname=None, listen_ip="0.0.0.0", listen_port=5010, buffer_size=2048, gateway_hosts=None):
        self.wr_outputq = weakref.ref(outputq)
        self.listen_ip = listen_ip
        self.listen_port = listen_port
        self.buffer_size = buffer_size

        self.hostname = hostname if hostname is not None else self.get_host_name()
        self.ip_addr = self.get_local_ipaddress(self.hostname)
        print(f"Your Computer host is: {self.hostname} IP Address is: {self.ip_addr}")

        self.forward_ips = []
        if gateway_hosts is not None:
            for host in gateway_hosts: 
                if (ip:=self.resolve_hostname(host)) is not None:
                   self.forward_ips.append(ip)
    
        print(f"gateway {self.forward_ips}")

        self.peer_queues = dict()

        self.output_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        self.processq = PeekabooQueue()

        #threads last after everything has been setup
        threading.Thread(target=self.listen_loop, args=(), daemon=True).start()
        threading.Thread(target=self.process_loop, args=(), daemon=True).start()

    def get_host_name(self):
        return socket.gethostname()

    def get_local_ipaddress(self,hostname):
        #ok get around having a 127.0.0.1 returned by connecting to my host time port
        #and getting local ip from socket
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        #s.connect((self.hostname, 37))  # Connect to my time port
        s.connect(("8.8.8.8", 80))  # Connect to my time port

        local_ip = s.getsockname()[0]
        s.close()
        return local_ip

    def get_ip_address(self,hostname):
        try:
            ip_address = socket.gethostbyname(hostname)
            print(f"The IP address of {hostname} is {ip_address}.")
            return ip_address
        except:
            print(f"Cannot resolve host {hostname}")
            return None

    def resolve_hostname(self,hostname):
        if hostname == self.hostname: #don't resolve yourself
          return None
        ip_address = self.get_ip_address(hostname)
        return ip_address
  
    def send_to(self,json_string, ip_addr):
        self.output_sock.sendto(json_string.encode("utf-8"), (ip_addr, self.listen_port))

    #send message to the given host/key pair
    def send_to_host_key(self, host, key, payload):
        json_data = {"from_host":self.hostname, "to_host": host, "key": key, "hops": 0, 
                     "src_path": [], "dest_path": [], "payload": payload}
        json_string = json.dumps(json_data)
        print(f"send to host/key js={json_string}")
        json_string = json.dumps(json_data)
        self.processq.put(json_string)

    #reply to the host/key pair peer that sent this message in messageq
    def respond(self, messageq, payload, key=None):
        if key is None:
            key = messageq.get_key()
        src_path = messageq.get_src_path()            
        json_data = {"from_host":self.hostname, "to_host": messageq.get_from_host(), "key": key, "hops": 0, 
                     "src_path": [], "dest_path": src_path, "payload": payload}
        json_string = json.dumps(json_data)
        json_string = json.dumps(json_data)
        self.processq.put(json_string)

    def process_loop(self):
        while True:
            json_string = self.processq.get()
            try:
                cmd = json.loads(json_string)        #string -> dict
                from_host = cmd['from_host']
                to_host = cmd['to_host']
                key = cmd.get('key',"default")
                src_path = cmd.get('src_path', [])
                dest_path = cmd.get('dest_path', [])
                hops = cmd.get('hops',0)
            except Exception as e:
                print(f"exception {e}")
                continue #ignore malformed json
            if to_host != self.hostname:
                #ok try to forward it isn't our host
                src_path.append(self.ip_addr)
                cmd['src_path'] = src_path
                cmd['hops'] = hops + 1
                ip = None
                if len(dest_path) > 0: #should send to next item in dest_path
                    ip = dest_path.pop()
                    cmd['dest_path']=dest_path
                json_string = json.dumps(cmd)
                if ip is not None: #we already have an ip from dest_path
                    self.send_to(json_string, ip)
                else:
                    for ip in self.forward_ips:
                        if ip in src_path:
                            #already been this way!!! skip it
                            continue
                        self.send_to(json_string, ip)
                if to_host != '255.255.255.255':        #don't process locally unless broadcast
                   continue
                if len(src_path) == 1: #i am sending this don't process locally
                    continue

           #process locally
            tag = f"{key}/{from_host}"
            try:
                peer_queue=self.peer_queues[tag]
                peer_queue.set_src_path(src_path)  #get latest src_path
            except KeyError:
                #not found, new entry
                peer_queue = UDPQueue(key=key, from_host=from_host, src_path = src_path)
                self.peer_queues[tag] = peer_queue
                self.wr_outputq().put([key, from_host, peer_queue])
 
            payload = cmd['payload']
            peer_queue.put(payload)

    def listen_loop(self):
        print(f"Listening on {self.listen_ip}:{self.listen_port}")
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.listen_ip, self.listen_port))

        while True:
            data, addr = sock.recvfrom(self.buffer_size)
            source_ip, source_port = addr  # Unpack the address tuple

            json_string = data.decode('utf-8')   #bytes -> string   
            self.processq.put(json_string)


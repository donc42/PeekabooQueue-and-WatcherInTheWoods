# FileWatcher for PeekabooQueue and WatcherInTheWoods
# Copyright (c) 2026 Don Calderwood
# Licensed under the MIT License
# See LICENSE file for details

import os
from pathlib import Path

class FileWatcherUnavailable(Exception):
    pass

#this class will watch the given path and optionally the given file in that directory
#filename = None will only watch directory
class FileWatcher:
    def __init__(self, path, queue, filename=None):
        try:
            from watchdog.observers import Observer
            from watchdog.events import FileSystemEventHandler
        except ImportError:
            raise FileWatcherUnavailable(
                "FileWatcher requires the 'watchdog' package.\n"
                "Install it with:\n\n    pip install watchdog\n"
            )

        self._Observer = Observer
        self._FileSystemEventHandler = FileSystemEventHandler
        path = os.path.expanduser(path)
        path = Path(path).resolve()
        path = os.path.os.path.abspath(path)
        self.path = path
        self.filename = filename
        self.fullpath = None
        if filename is not None: #need to construct a file path to check in handler
            self.fullpath = os.path.join(self.path, self.filename)
        print(self.fullpath)
        self.queue = queue
        self._observer = None

        self.start()

    def start(self):
        class Handler(self._FileSystemEventHandler):
            def on_modified(s, event):
                if not event.is_directory:
                    if self.fullpath is not None: #looking for particular file
                        if event.src_path == self.fullpath:
                            self.queue.put(("Modified", self.filename))
                    else:       
                        self.queue.put(("Modified", event.src_path))

            def on_created(s, event):
                if not event.is_directory:
                     if self.fullpath is not None: #looking for particular file
                         if event.src_path == self.fullpath:
                             self.queue.put(("Created", self.filename))
                     else:       
                         self.queue.put(("Created", event.src_path))

            def on_deleted(s, event):
                if not event.is_directory:
                     if self.fullpath is not None: #looking for particular file
                         if event.src_path == self.fullpath:
                             self.queue.put(("Deleted", self.filename))
                     else:       
                         self.queue.put(("Deleted", event.src_path))

        handler = Handler()
        self._observer = self._Observer()
        self._observer.schedule(handler, self.path, recursive=False)
        self._observer.start()

    def stop(self):
        if self._observer:
            self._observer.stop()
            self._observer.join()

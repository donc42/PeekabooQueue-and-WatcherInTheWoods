**Use at your own risk.**

This software was written for my own real-world systems, including heavy machinery control. While I run it daily in production environments, it comes with no warranties or guarantees. If you choose to use it in safety-critical applications, you assume all responsibility.

# PeekabooQueue-and-WatcherInTheWoods

“We watch. We wait. We don’t spin.”

A zero-dependency, base-Python event coordination system built for those who hate spin loops, polling, and asyncio.
No pip install. No requirements.txt. No dependency hell.
Just drop the files in a directory and run.

### Philosophy

After 47 years of programming, I got tired of CPU-wasting spin loops and Python’s fragile dependency system. I built this because I missed the clean WAIT statement from ALGOL on Burroughs/Unisys systems.
PeekabooQueue is a queue.Queue subclass that lets you wait efficiently without polling.
WatcherInTheWoods lets you wait on multiple different objects at once (queues, sockets, signals, files, timers, processes, etc).
PeekabooQueue is named after the Siouxsie and the Banshees song “Peek-a-boo” (1988).
WatcherInTheWoods is named after the 1980 horror film.

### How to Use

python3 peekaboo_exhibitionist.py

This shows 18 working examples. Each example is self-documenting.

### Contributing

This is a finished tool. I am not accepting pull requests or feature requests. Feel free to fork it.

### License

MIT License

Copyright © 2026 Don Calderwood

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
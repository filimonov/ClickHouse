#!/usr/bin/env python3
"""TCP proxy with one shared token bucket on the client->upstream direction (a slow uplink).

Bytes are forwarded verbatim, so SigV4 and Expect: 100-continue are untouched. All connections share
one bucket, granted in FIFO order in 16 KiB chunks. Rate 0 = unlimited.
The listening socket has a 64 KiB receive buffer (RCVBUF env), so a client cannot park megabytes of body
in the proxy's kernel buffer: like a real slow link, the sender's in-flight data stays near the window.
Control (CTL_PORT): GET /rate?bps=N sets the rate; GET /stats returns JSON. Every 5 s one stats line is
printed: time, rate, bytes up/down since start, bytes up in the last 5 s, open connections.
"""
import asyncio
import json
import os
import socket
import time

UP_HOST, UP_PORT = os.environ.get("UPSTREAM", "rustfs1:11121").split(":")
LISTEN = int(os.environ.get("LISTEN_PORT", "11121"))
CTL = int(os.environ.get("CTL_PORT", "8475"))
CHUNK = 16384

state = {"bps": int(os.environ.get("RATE_BPS", "0")), "up": 0, "down": 0, "conns": 0, "conns_total": 0}
lock = None
next_free = [0.0]


async def take(n):
    bps = state["bps"]
    if bps <= 0:
        return
    async with lock:
        now = time.monotonic()
        start = max(now, next_free[0])
        next_free[0] = start + n / bps
        delay = next_free[0] - now
    if delay > 0:
        await asyncio.sleep(delay)


async def pump(reader, writer, throttled):
    try:
        while True:
            data = await reader.read(CHUNK)
            if not data:
                break
            if throttled:
                await take(len(data))
                state["up"] += len(data)
            else:
                state["down"] += len(data)
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle(creader, cwriter):
    state["conns"] += 1
    state["conns_total"] += 1
    try:
        ureader, uwriter = await asyncio.open_connection(UP_HOST, int(UP_PORT))
    except Exception:
        cwriter.close()
        state["conns"] -= 1
        return
    await asyncio.gather(pump(creader, uwriter, True), pump(ureader, cwriter, False))
    state["conns"] -= 1


async def ctl(reader, writer):
    line = (await reader.readline()).decode(errors="replace")
    while (await reader.readline()) not in (b"\r\n", b"\n", b""):
        pass
    path = line.split(" ")[1] if " " in line else "/"
    if path.startswith("/rate"):
        state["bps"] = int(path.split("bps=")[1])
    body = json.dumps(state).encode()
    writer.write(b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
    await writer.drain()
    writer.close()


async def reporter():
    last = 0
    while True:
        await asyncio.sleep(5)
        up = state["up"]
        print(f"{time.strftime('%H:%M:%S', time.gmtime())} bps={state['bps']} up={up} down={state['down']} "
              f"up_5s={up - last} conns={state['conns']} conns_total={state['conns_total']}", flush=True)
        last = up


async def main():
    global lock
    lock = asyncio.Lock()
    ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(os.environ.get("RCVBUF", "65536")))
    ls.bind(("0.0.0.0", LISTEN))
    ls.listen(1024)
    await asyncio.start_server(handle, sock=ls, limit=CHUNK)
    await asyncio.start_server(ctl, "0.0.0.0", CTL)
    print(f"proxy :{LISTEN} -> {UP_HOST}:{UP_PORT}, ctl :{CTL}, bps={state['bps']}", flush=True)
    await reporter()


asyncio.run(main())

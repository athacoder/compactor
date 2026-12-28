"""A file server that answers as slowly as cloud storage, for measuring on one laptop."""

from __future__ import annotations

import asyncio
import threading
from contextlib import contextmanager
from pathlib import Path


class SlowStore:
    """Serves a folder over HTTP. Every request waits `delay`; each connection sends at `mbps`."""

    def __init__(self, root: Path, delay: float, mbps: float):
        self.root, self.delay, self.rate = root.resolve(), delay, mbps * 1e6
        self.requests = 0

    async def _serve(self, reader, writer) -> None:
        try:
            while line := await reader.readline():
                method, path, _ = line.decode().split(" ", 2)
                head = {}
                while (raw := (await reader.readline()).decode().strip()) != "":
                    k, v = raw.split(":", 1)
                    head[k.lower()] = v.strip()
                file = (self.root / path.lstrip("/").split("?")[0]).resolve()
                self.requests += 1
                await asyncio.sleep(self.delay)
                if method == "PUT":
                    size = int(head["content-length"])
                    file.parent.mkdir(parents=True, exist_ok=True)
                    file.write_bytes(await reader.readexactly(size))
                    await asyncio.sleep(size / self.rate)
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    continue
                if not file.is_relative_to(self.root) or not file.is_file():
                    writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    continue
                size = file.stat().st_size
                first, last, status = 0, size - 1, "200 OK"
                extra = ""
                if "range" in head:
                    a, b = head["range"].removeprefix("bytes=").split("-")
                    first = int(a) if a else size - int(b)
                    last = min(int(b), last) if a and b else last
                    status = "206 Partial Content"
                    extra = f"Content-Range: bytes {first}-{last}/{size}\r\n"
                length = last - first + 1
                writer.write(
                    f"HTTP/1.1 {status}\r\nContent-Length: {length}\r\nAccept-Ranges: bytes\r\n"
                    f"{extra}\r\n".encode()
                )
                if method == "GET":
                    with file.open("rb") as f:
                        f.seek(first)
                        body = f.read(length)
                    await asyncio.sleep(length / self.rate)
                    writer.write(body)
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            writer.close()

    @contextmanager
    def running(self):
        """Yields the address."""
        loop = asyncio.new_event_loop()
        server = loop.run_until_complete(asyncio.start_server(self._serve, "127.0.0.1", 0))
        thread = threading.Thread(target=loop.run_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        finally:

            async def close():
                server.close()
                for task in asyncio.all_tasks() - {asyncio.current_task()}:
                    task.cancel()

            asyncio.run_coroutine_threadsafe(close(), loop).result()
            loop.call_soon_threadsafe(loop.stop)
            thread.join()

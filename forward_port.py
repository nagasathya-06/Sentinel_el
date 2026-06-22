import asyncio
import sys


async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def handle_client(local_reader, local_writer, remote_host, remote_port):
    try:
        remote_reader, remote_writer = await asyncio.open_connection(
            remote_host,
            remote_port,
        )
    except OSError as exc:
        print(f"Could not connect to {remote_host}:{remote_port}: {exc}")
        local_writer.close()
        await local_writer.wait_closed()
        return

    await asyncio.gather(
        pipe(local_reader, remote_writer),
        pipe(remote_reader, local_writer),
    )


async def main():
    if len(sys.argv) != 4:
        print("Usage: python forward_port.py <LOCAL_PORT> <REMOTE_HOST> <REMOTE_PORT>")
        print("Example: python forward_port.py 8002 192.168.1.25 8002")
        return 1

    local_port = int(sys.argv[1])
    remote_host = sys.argv[2]
    remote_port = int(sys.argv[3])

    server = await asyncio.start_server(
        lambda reader, writer: handle_client(
            reader,
            writer,
            remote_host,
            remote_port,
        ),
        "127.0.0.1",
        local_port,
    )

    print(f"Forwarding localhost:{local_port} -> {remote_host}:{remote_port}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

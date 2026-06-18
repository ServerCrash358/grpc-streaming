"""
client.py — a chat client demonstrating both directions at once.

Usage (run the server first, then open two terminals):
    python client.py alice
    python client.py bob

Type messages and press Enter; you'll see everyone's messages (including the
other client's) appear in real time. That simultaneity is the bidirectional
stream at work: the send loop and receive loop run concurrently over one call.
"""

from __future__ import annotations

import asyncio
import sys
import time

import grpc

import chat_pb2
import chat_pb2_grpc


async def _outgoing(user: str, send_queue: asyncio.Queue[str]):
    """Yield ChatMessages from a queue fed by keyboard input. This async
    generator IS the client→server stream."""
    while True:
        text = await send_queue.get()
        yield chat_pb2.ChatMessage(user=user, text=text, ts=int(time.time() * 1000))


async def _read_keyboard(send_queue: asyncio.Queue[str]) -> None:
    loop = asyncio.get_running_loop()
    while True:
        # input() is blocking; run it in a thread so the event loop keeps
        # servicing the receive stream while we wait for the user to type.
        line = await loop.run_in_executor(None, sys.stdin.readline)
        await send_queue.put(line.rstrip("\n"))


async def chat(user: str) -> None:
    async with grpc.aio.insecure_channel("localhost:50051") as channel:
        stub = chat_pb2_grpc.ChatRoomStub(channel)
        send_queue: asyncio.Queue[str] = asyncio.Queue()

        # Opening the bidi call: hand it our outgoing stream, get back an
        # iterator of incoming messages.
        call = stub.Chat(_outgoing(user, send_queue))

        asyncio.create_task(_read_keyboard(send_queue))
        print(f"connected as {user} — type and press Enter")

        # Concurrently consume everything the server streams back.
        async for msg in call:
            if msg.user != user:                       # don't echo our own lines
                print(f"  {msg.user}: {msg.text}")


if __name__ == "__main__":
    username = sys.argv[1] if len(sys.argv) > 1 else "anon"
    try:
        asyncio.run(chat(username))
    except KeyboardInterrupt:
        pass

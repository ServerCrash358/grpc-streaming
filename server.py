"""
server.py — an async gRPC chat server with a bidirectional streaming RPC.

The Chat RPC receives an async iterator of incoming messages (what this client
typed) and must YIELD an async iterator of outgoing messages (everything the
room is saying). Those two flows run concurrently for the life of the call:

    incoming (client → server):  a background task drains request_iterator and
                                  fans each message out to every connected client
    outgoing (server → client):  this coroutine pulls from THIS client's personal
                                  queue and yields, which gRPC streams back

A per-client asyncio.Queue is the bridge: the broadcaster pushes into every
queue; each Chat call yields out of its own. This decouples senders from
receivers — a slow reader can't block a fast writer.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import grpc

import chat_pb2
import chat_pb2_grpc


class ChatRoom(chat_pb2_grpc.ChatRoomServicer):
    def __init__(self) -> None:
        # One queue per connected client. The set IS the room roster.
        self._subscribers: set[asyncio.Queue[chat_pb2.ChatMessage]] = set()

    async def _broadcast(self, msg: chat_pb2.ChatMessage) -> None:
        for q in self._subscribers:
            q.put_nowait(msg)

    async def Chat(
        self,
        request_iterator: AsyncIterator[chat_pb2.ChatMessage],
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[chat_pb2.ChatMessage]:
        my_queue: asyncio.Queue[chat_pb2.ChatMessage] = asyncio.Queue()
        self._subscribers.add(my_queue)

        async def pump_incoming() -> None:
            # Drain what THIS client sends and broadcast it to the whole room.
            async for incoming in request_iterator:
                incoming.ts = int(time.time() * 1000)   # stamp on arrival
                print(f"[{incoming.user}] {incoming.text}")
                await self._broadcast(incoming)

        reader = asyncio.create_task(pump_incoming())
        try:
            # Concurrently, stream the room's messages back to this client.
            while True:
                msg = await my_queue.get()
                yield msg
        finally:
            # Client disconnected (or task cancelled): clean up the roster so we
            # don't broadcast into a dead queue forever.
            reader.cancel()
            self._subscribers.discard(my_queue)


async def serve() -> None:
    server = grpc.aio.server()
    chat_pb2_grpc.add_ChatRoomServicer_to_server(ChatRoom(), server)
    server.add_insecure_port("[::]:50051")
    await server.start()
    print("ChatRoom gRPC server listening on :50051")
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(serve())

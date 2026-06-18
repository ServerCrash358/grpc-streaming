# gRPC bidirectional streaming — chat room (Python)

A minimal but real gRPC service whose single RPC is **bidirectional streaming**:
many clients connect, each sends a stream of messages, and the server streams
every message back out to everyone — a live chat room.

## The four gRPC RPC types

The kind of RPC is decided entirely by where `stream` appears in the `.proto`:

| Type | Signature | Example |
|------|-----------|---------|
| Unary | `rpc F(Req) returns (Reply)` | normal request/response |
| Server streaming | `rpc F(Req) returns (stream Reply)` | "subscribe to updates" |
| Client streaming | `rpc F(stream Req) returns (Reply)` | "upload chunks, get one ack" |
| **Bidirectional** | `rpc F(stream Req) returns (stream Reply)` | **chat, live collaboration** |

Bidirectional runs over **one long-lived HTTP/2 stream**. Both sides send
whenever they want — there's no lock-step. That's why you can type a message at
the same moment you receive someone else's.

## Files

| File | Role |
|------|------|
| `chat.proto` | the contract — one bidi `Chat` RPC + `ChatMessage` |
| `server.py` | async server: per-client queue + broadcast fan-out |
| `client.py` | async client: keyboard send loop + receive loop, concurrently |
| `generate.sh` | compiles the proto into `chat_pb2.py` / `chat_pb2_grpc.py` |
| `chat_pb2*.py` | generated code (don't edit) |

## Run it

```bash
pip install -r requirements.txt
./generate.sh                 # regenerate stubs if you change the .proto

python server.py              # terminal 1
python client.py alice        # terminal 2 — type and press Enter
python client.py bob          # terminal 3 — sees alice's messages live
```

## How the concurrency works

- **Server** — each `Chat` call spawns a background task that drains the
  client's incoming stream and broadcasts to every connected client's
  `asyncio.Queue`; meanwhile the call itself yields from *its own* queue back to
  that client. Senders and receivers are decoupled, so a slow reader can't stall
  a fast writer. When a client disconnects, the `finally` removes its queue from
  the roster.
- **Client** — `input()` is blocking, so it runs in a thread executor; the event
  loop stays free to consume the server's stream. Send loop and receive loop run
  at the same time over the single call.

> Verified working: a scripted two-client test confirmed alice's message is
> broadcast and received by bob through the server.

## What this is the basis for

Bidirectional streaming underlies live dashboards, collaborative editing,
multiplayer state sync, and streaming LLM token transport. The same pattern
(per-connection queue + broadcaster) scales to those by swapping the in-memory
roster for Redis pub/sub or a message bus.

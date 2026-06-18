#!/usr/bin/env bash
# generate.sh — compile chat.proto into Python stubs.
#
# protoc reads the .proto contract and generates two files you import but never
# edit by hand:
#   chat_pb2.py       → the message classes (ChatMessage)
#   chat_pb2_grpc.py  → the client Stub + server Servicer base class
#
# Re-run this whenever you change chat.proto.
set -euo pipefail

python -m grpc_tools.protoc \
    -I. \
    --python_out=. \
    --grpc_python_out=. \
    chat.proto

echo "generated chat_pb2.py and chat_pb2_grpc.py"

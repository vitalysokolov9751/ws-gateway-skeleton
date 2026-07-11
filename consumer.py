"""Example consumer: connect to the gateway UDS, read length-prefixed frames."""
import socket
import struct
import sys

path = sys.argv[1] if len(sys.argv) > 1 else "/tmp/gw.sock"
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(path)
print(f"connected to {path}")


def recvn(n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("gateway closed")
        buf += chunk
    return buf


while True:
    (length,) = struct.unpack(">I", recvn(4))
    payload = recvn(length)
    print(f"frame {length}B: {payload[:120].decode('utf-8', 'replace')}")

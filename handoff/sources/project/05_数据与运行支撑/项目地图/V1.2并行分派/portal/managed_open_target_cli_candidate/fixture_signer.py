"""Test-only client for one in-memory Ed25519 signer on loopback."""
import socket
import sys

if sys.argv[2] == "malformed":
    print("not-a-signature")
elif sys.argv[2] == "failed":
    raise SystemExit(19)
else:
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5) as conn:
        conn.sendall(sys.argv[2].encode() + b"\n" + sys.stdin.buffer.read())
        conn.shutdown(socket.SHUT_WR)
        sys.stdout.buffer.write(conn.makefile("rb").read(130))

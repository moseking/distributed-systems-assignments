"""One request and one response per connection; TCP is a byte stream."""
import json
import struct

MAX_FRAME = 4 * 1024 * 1024


class ProtocolError(RuntimeError):
    pass


def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk: raise ProtocolError("Connection ended during frame")
        data.extend(chunk)
    return bytes(data)


def send_message(sock, data):
    payload = json.dumps(data, ensure_ascii=False, allow_nan=False).encode('utf8')
    if not 0 < len(payload) <= MAX_FRAME: raise ProtocolError("Frame too large or empty")
    sock.sendall(struct.pack('!I', len(payload)) + payload)


def receive_message(sock):
    size = struct.unpack('!I', recv_exact(sock, 4))[0]
    if not 0 < size <= MAX_FRAME: raise ProtocolError("Invalid frame length")
    try:
        value = json.loads(recv_exact(sock, size).decode('utf8'))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ProtocolError("Invalid UTF-8 JSON") from error
    if not isinstance(value, dict): raise ProtocolError("JSON object required")
    return value

"""Bounded socket RPC; remote errors are distinguished from transport errors."""
import socket
import uuid
from network.protocol import send_message, receive_message, ProtocolError


class TransportError(RuntimeError):
    pass


class RemoteError(RuntimeError):
    def __init__(self, kind, message):
        super().__init__(f'{kind}: {message}')
        self.kind = kind


def rpc(endpoint, request, timeout=0.4):
    request = {**request, 'request_id':uuid.uuid4().hex}
    try:
        with socket.create_connection(tuple(endpoint), timeout=timeout) as sock:
            sock.settimeout(timeout)
            send_message(sock, request)
            response = receive_message(sock)
    except (OSError, ProtocolError) as error:
        raise TransportError(str(error)) from error
    if response.get('request_id') != request['request_id']:
        raise TransportError('Mismatched response request ID')
    if response.get('ok') is not True:
        err = response.get('error', {})
        raise RemoteError(err.get('type','RemoteError'),err.get('message','unknown'))
    return response['result']

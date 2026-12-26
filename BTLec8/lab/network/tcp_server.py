"""Reusable threaded listener, with bounded connections and controlled shutdown."""
import socketserver
import threading
from network.protocol import receive_message, send_message
from network.tcp_client import RemoteError


class RPCServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, endpoint, dispatch, timeout=1.0):
        self.dispatch = dispatch
        self.connection_timeout = timeout
        super().__init__(tuple(endpoint), RPCHandler)

    def stop_async(self):
        threading.Thread(target=self.shutdown, daemon=True).start()


class RPCHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(self.server.connection_timeout)
        request = {}
        try:
            request = receive_message(self.request)
            result = self.server.dispatch(request)
            response = {'ok':True, 'result':result}
        except Exception as error:
            # Forward the original remote error type across replica-to-replica RPC.
            kind = error.kind if isinstance(error, RemoteError) else type(error).__name__
            response = {'ok':False, 'error':{'type':kind, 'message':str(error)}}
        response['request_id'] = request.get('request_id')
        try:
            send_message(self.request, response)
        except (OSError, RuntimeError):
            pass  # Client may have timed out; applied writes are not rolled back.

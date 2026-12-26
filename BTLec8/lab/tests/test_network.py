import json
import socket
import struct
import threading
import time
from network.protocol import send_message, receive_message, ProtocolError, MAX_FRAME
from tests.common import RecordedTest, case


class NetworkUnitTests(RecordedTest):
    @case('T50','TCP fragmented frame reassembly','JSON frame sent in 2-byte chunks','receive same UTF-8 object')
    def test_fragmented(self):
        a,b=socket.socketpair(); obj={'value':'Tiếng Việt','version':1}
        payload=json.dumps(obj,ensure_ascii=False).encode('utf8'); framed=struct.pack('!I',len(payload))+payload
        def send():
            with a:
                for i in range(0,len(framed),2): a.sendall(framed[i:i+2])
        worker=threading.Thread(target=send); worker.start()
        with b: result=receive_message(b)
        worker.join(); self.assertEqual(result,obj); self.seen(received=result)

    @case('T51','Oversized frame rejection','header announces MAX_FRAME+1 bytes','ProtocolError before reading payload')
    def test_oversize(self):
        a,b=socket.socketpair()
        with a,b:
            a.sendall(struct.pack('!I',MAX_FRAME+1))
            with self.assertRaises(ProtocolError): receive_message(b)
        self.seen(error='ProtocolError',max_frame=MAX_FRAME)

    @case('T52','Truncated frame EOF','header length20, body2 bytes then close','ProtocolError, no hanging receive')
    def test_truncated(self):
        a,b=socket.socketpair(); a.sendall(struct.pack('!I',20)+b'{}'); a.close()
        with b:
            with self.assertRaises(ProtocolError): receive_message(b)
        self.seen(error='ProtocolError')

    @case('T53','Malformed JSON rejected','frame contains non-JSON text','ProtocolError')
    def test_bad_json(self):
        a,b=socket.socketpair()
        with a,b:
            a.sendall(struct.pack('!I',4)+b'nope')
            with self.assertRaises(ProtocolError): receive_message(b)
        self.seen(error='ProtocolError')

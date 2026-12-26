"""Thread-safe, real event log with a short monitoring tail."""
import threading
from datetime import datetime, timezone


class Trace:
    def __init__(self, actor):
        self.actor = actor
        self.events = []
        self.lock = threading.Lock()

    def emit(self, category, message):
        line = f'[{self.actor}][{category}] {message}'
        with self.lock:
            self.events.append(line)
            self.events = self.events[-200:]
            print(datetime.now(timezone.utc).isoformat()+' '+line, flush=True)

    def tail(self):
        with self.lock: return list(self.events[-25:])

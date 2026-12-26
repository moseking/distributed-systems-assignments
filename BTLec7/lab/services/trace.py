"""Trace events are emitted only by actual operations and state transitions."""
import json
from pathlib import Path


class Trace:
    def __init__(self, echo=True):
        self.echo = echo
        self.events = []

    def emit(self, actor, message):
        line = f"[{actor}] {message}"
        self.events.append(line)
        if self.echo:
            print(line, flush=True)

    def save(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text("\n".join(self.events) + "\n", encoding="utf-8")

    def save_json(self, path, state):
        Path(path).write_text(json.dumps({"events": self.events, "state": state}, indent=2), encoding="utf-8")

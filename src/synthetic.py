"""Validate the laboratory provider's five numbered SSE events and terminal event."""

import json


class SyntheticStream:
    """Consume lines without buffering an entire response or changing the relayed bytes."""

    def __init__(self):
        self.chunks = []
        self.done = False
        self.invalid = False
        self._event = None
        self._data = None

    def feed(self, line):
        """Return True at the blank line ending a valid numbered event."""
        if self.invalid:
            return False
        line = line.rstrip(b"\r\n")
        if line.startswith(b":"):
            return False
        if line:
            name, _, value = line.partition(b":")
            if self.done or len(line) > 4096:
                self.invalid = True
            elif name == b"event" and self._event is None:
                self._event = value.removeprefix(b" ")
            elif name == b"data" and self._data is None:
                self._data = value
            else:
                # The controlled simulator emits exactly one data field per event.
                self.invalid = True
            return False
        if self._data is None and self._event is None:
            return False
        kind, data = self._event, self._data
        self._event = self._data = None
        try:
            payload = json.loads((data or b"").decode("utf-8"))
        except (ValueError, RecursionError):
            self.invalid = True
            return False
        if kind == b"done" and payload == {} and len(self.chunks) == 5:
            self.done = True
            return False
        if (
            kind in (None, b"message")
            and isinstance(payload, dict)
            and type(payload.get("index")) is int
            and payload["index"] == len(self.chunks) < 5
        ):
            self.chunks.append(payload["index"])
            return True
        self.invalid = True
        return False

    @property
    def outcome(self):
        return "success" if self.done and not self.invalid else "truncated"

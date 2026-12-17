"""Parse a single OpenAI-compatible text completion without retaining generated text."""

import json


class ChatStream:
    def __init__(self):
        self.finish = None
        self.usage = None
        self.done = False
        self.content_events = 0
        self.characters = 0
        self._data = []
        self._size = 0

    def feed(self, line):
        """Consume an SSE line, returning True only for a nonempty content delta."""
        line = line.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            self._size += len(line)
            if self._size > 1_048_576:
                raise ValueError("SSE event exceeds 1 MiB")
            self._data.append(line[5:].lstrip(b" "))
        if line or not self._data:
            return False
        data = b"\n".join(self._data)
        self._data.clear()
        self._size = 0
        if self.done:
            raise ValueError("Event after [DONE]")
        if data == b"[DONE]":
            self.done = True
            return False
        event = json.loads(data)
        if not isinstance(event, dict) or "error" in event:
            raise ValueError("Invalid provider event")
        usage = event.get("usage")
        if usage is not None:
            if not isinstance(usage, dict) or self.usage is not None:
                raise ValueError("Invalid usage event")
            counts = [
                usage.get(key) for key in ("prompt_tokens", "completion_tokens", "total_tokens")
            ]
            if any(type(n) is not int or n < 0 for n in counts) or sum(counts[:2]) != counts[2]:
                raise ValueError("Invalid token counts")
            self.usage = counts
        choices = event.get("choices")
        if choices == [] and usage is not None:
            return False
        if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
            raise ValueError("Expected one streamed choice")
        choice = choices[0]
        if choice.get("index") != 0:
            raise ValueError("Unexpected choice")
        delta = choice.get("delta")
        if self.finish is not None:
            if usage is not None and delta == {} and choice.get("finish_reason") is None:
                return False
            raise ValueError("Unexpected choice after finish")
        if not isinstance(delta, dict):
            # The caller supplied valid bytes. The encoded protocol value is wrong.
            raise ValueError("Invalid delta")  # noqa: TRY004
        text = delta.get("content")
        if text is not None and not isinstance(text, str):
            raise ValueError("Invalid content")
        reason = choice.get("finish_reason")
        if reason not in (None, "stop", "length", "content_filter", "tool_calls", "function_call"):
            raise ValueError("Invalid finish reason")
        self.finish = reason
        if not text:
            return False
        self.content_events += 1
        self.characters += len(text)
        return True

    def summary(self):
        complete = (
            self.done
            and not self._data
            and self.finish in ("length", "stop")
            and self.content_events > 0
        )
        prompt, generated, _ = self.usage or (None, None, None)
        return {
            "finish": self.finish,
            "done": self.done,
            "prompt_tokens": prompt,
            "completion_tokens": generated,
            "content_events": self.content_events,
            "characters": self.characters,
            "outcome": "success" if complete else "incomplete",
        }

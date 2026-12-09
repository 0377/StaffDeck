"""Public reply projection, separate from model traces and runtime control messages."""

from collections.abc import Callable
import re
from typing import Any

from staffdeck_harness.public_output import split_stream_output, staffdeck_output_text
_POSSIBLE_CONTROL_LINE = re.compile(r"^[ \t]*[\{`]", re.MULTILINE)


class ReplyStream:
    """A turn-local append/replace stream; the transport owns persistence and delivery."""

    def __init__(self, publish: Callable[[str, dict[str, Any]], None]):
        self.publish = publish
        self.text = ""
        self._pending = ""

    def on_delta(self, text: str) -> None:
        content, self._pending = split_stream_output(self._pending + text)
        self._append(content)

    def _append(self, text: str) -> None:
        if text:
            self.publish("stream_delta", {"content": text})
            self.text += text

    def on_replace(self, text: str) -> None:
        self._pending = ""
        text = staffdeck_output_text(text)
        if text == self.text:
            return
        if not self.text:
            self._append(text)
        else:
            self.publish("stream_replace", {"content": text})
            self.text = text

    def finish(self) -> bool:
        # The coordinator still has to persist the authoritative assistant message.
        # stream_end is emitted by the transport only after that persistence succeeds.
        self._append(staffdeck_output_text(self._pending))
        self._pending = ""
        return True


class PublicTextProjection:
    """Stream plain text, but hold possible native-result envelopes until final validation.

    A JSON/code-prefixed answer is intentionally buffered, not discarded. Its final public
    representation is reconciled by the coordinator, including legitimate user-requested JSON.
    No partial JSON, escape sequence or internal status field is exposed while classifying it.
    """

    def __init__(self, emit: Callable[[str], None]):
        self.emit = emit
        self.pending = ""
        self.line_start = True
        self.buffered = False

    def feed(self, text: str) -> None:
        if self.buffered:
            return
        # 即使正文已开始，也要检查新的行首。末尾的 finish JSON 可能在独立一行出现。
        prefix = "" if self.line_start else "x"
        chunk = prefix + self.pending + text
        control = _POSSIBLE_CONTROL_LINE.search(chunk)
        if control:
            visible = chunk[len(prefix):control.start()]
            if visible:
                self.emit(visible)
            self.buffered = True
            return
        last_line = chunk.rsplit("\n", 1)[-1]
        self.line_start = not last_line.strip()
        self.pending = last_line if self.line_start else ""
        visible = chunk[len(prefix):len(chunk) - len(self.pending)]
        if visible:
            self.emit(visible)


def reconcile_reply(sink: Any, reply: str, streamed: str = "") -> None:
    """Commit a final public representation without appending a second whole answer."""
    replace = getattr(sink, "on_replace", None)
    if callable(replace):
        replace(reply)
    elif reply != streamed:
        # Older append-only consumers can safely receive a missing suffix, not a second reply.
        if not streamed or reply.startswith(streamed):
            sink.on_delta(reply[len(streamed):])

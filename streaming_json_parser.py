
from types import MappingProxyType
import json


class StreamingJsonParser:
    """
    Streaming JSON Parser for incremental processing of JSON data.

    Subset / assumptions (per task spec):
      - Values are either strings or objects (nested objects allowed).
      - Duplicate keys and escape-sequence edge cases are not expected by the task,
        but basic backslash handling is tolerated so partial parsing remains robust.
      - Intermediate input may be incomplete / temporarily invalid; the final stream
        (when fully received) is valid JSON.

    Streaming semantics required by the task:
      - Do NOT surface partial keys. A key appears in the result only after its value
        type is known.
      - String value: as soon as the opening quote after the colon is seen, surface
        the key with an empty string, then stream partial content as it arrives,
        without requiring the closing quote.
        Example: '{"foo": "bar'  -> {"foo": "bar"}
      - Object value: as soon as the opening brace after the colon is seen, surface
        the key with an empty object {}. We do not stream the object's inner pairs
        in partial mode; the complete object appears only after the whole JSON is complete.
        Example: '{"meta": {'  -> {"meta": {}}
      - When the top-level JSON becomes complete (brace-balanced and not in a string),
        `get()` returns the fully parsed Python object via `json.loads(...)`.

    Performance characteristics:
      - consume(): O(1) — append chunk to an internal list and update counters.
      - get(): O(ΔN) to process only new characters since the last call; O(1) work per char.
               When the top-level JSON becomes complete, a single O(N) join + O(N) json.loads
               is performed exactly once to return the final object.
      - Space: O(N) for the accumulated buffer, plus O(k) for the current partial value.

    Public API:
      - __init__()
      - consume(buffer: str)
      - get() -> dict
    """

    def __init__(self):
        # Buffer
        self.buffer_parts = []               # list[str]
        self.total_length = 0
        self.needs_reparse = False

        # Progress through buffer_parts
        self.last_processed_part_idx = 0
        self.last_processed_char_idx = 0

        # Partial-mode state machine
        # States: START, IN_OBJECT, PARSING_KEY, EXPECT_COLON, EXPECT_VALUE,
        #         PARSING_STRING_VALUE, PARSING_OBJECT_VALUE, VALUE_COMPLETE, COMPLETE
        self.parsing_state = "START"
        self.current_result = {}

        self.current_key = None
        self.current_key_parts = []
        self.current_value_parts = []
        self.value_type_determined = False

        # Escape handling for key/value parsing
        self.kv_escape_next = False

        # Cached materialization of the partial string value
        self._current_value_cache = ""
        self._current_value_cache_len = 0

        # Object-value tracker (for the value tied to current_key)
        self.obj_in_string = False
        self.obj_escape_next = False
        self.obj_depth = 0

        # Completeness tracker (lexer-level, independent of the above)
        self.brace_depth = 0
        self.seen_opening = False
        self.lex_in_string = False
        self.lex_escape_next = False
        self._is_complete_candidate = False

        # Full-buffer cache for join (''.join(buffer_parts)) when needed
        self._cached_full_buffer = None
        self._cache_valid = False

    # ----------------------- Public API -----------------------

    def consume(self, chunk: str) -> None:
        """Append a new chunk to the stream. O(1)."""
        if not chunk:
            return
        self.buffer_parts.append(chunk)
        self.total_length += len(chunk)
        self.needs_reparse = True
        self._cache_valid = False  # invalidate joined cache

    def get(self):
        """
        Return the current parsed snapshot as a Python dict.

        Steps:
          1) Incrementally process any new characters (O(ΔN)).
          2) If streaming a string value, materialize its partial text at most once.
          3) If the buffer is a complete top-level JSON, return json.loads of the full buffer.
          4) Otherwise, return the current partial view (shallow copy to avoid external mutation).
        """
        if self.needs_reparse:
            self._process_new_content()
            self.needs_reparse = False

        # Refresh partial string cache at most once per get()
        if self.value_type_determined and self.parsing_state == "PARSING_STRING_VALUE":
            if len(self.current_value_parts) != self._current_value_cache_len:
                self._current_value_cache = ''.join(self.current_value_parts)
                self._current_value_cache_len = len(self.current_value_parts)
            if self.current_key is not None:
                self.current_result[self.current_key] = self._current_value_cache

        # If the top-level looks complete, parse the full object now (single O(N) join + O(N) loads)
        if self._is_complete_candidate:
            try:
                full = self._get_full_buffer()
                out = json.loads(full)
                self._reset_to_complete_state()
                return out
            except json.JSONDecodeError:
                # Rare: completeness heuristic said "maybe", but the buffer isn't parseable yet.
                # Fall back to partial view until more data arrives.
                pass

        # Return a copy so callers can't mutate the internal dict
        return self.current_result.copy()

    # ----------------------- Internals -----------------------

    def _get_full_buffer(self) -> str:
        """Join parts into a single string. O(N) when cache is invalidated by consume()."""
        if not self._cache_valid:
            self._cached_full_buffer = ''.join(self.buffer_parts)
            self._cache_valid = True
        return self._cached_full_buffer

    def _reset_to_complete_state(self) -> None:
        """After successful full parse, mark complete and reset partial-mode state."""
        self.last_processed_part_idx = len(self.buffer_parts)
        self.last_processed_char_idx = 0
        self.parsing_state = "COMPLETE"
        self.current_result = {}
        self.current_key = None
        self.current_key_parts = []
        self.current_value_parts = []
        self.value_type_determined = False
        self.kv_escape_next = False
        self._current_value_cache = ""
        self._current_value_cache_len = 0

        # Reset object-value trackers
        self.obj_in_string = False
        self.obj_escape_next = False
        self.obj_depth = 0

        # Reset completeness tracker
        self.brace_depth = 0
        self.seen_opening = False
        self.lex_in_string = False
        self.lex_escape_next = False
        self._is_complete_candidate = False
        # Note: we intentionally do not clear buffer_parts;
        #       callers may append more JSON later.

    def _process_new_content(self) -> None:
        """Process only the new characters since the last get()/consume()."""
        part_idx = self.last_processed_part_idx
        char_idx = self.last_processed_char_idx

        while part_idx < len(self.buffer_parts):
            part = self.buffer_parts[part_idx]
            while char_idx < len(part):
                ch = part[char_idx]
                self._update_completeness_tracker(ch)
                self._process_character_state_machine(ch)
                char_idx += 1
            part_idx += 1
            char_idx = 0

        self.last_processed_part_idx = part_idx
        self.last_processed_char_idx = char_idx

    # --------- Completeness tracker (lexer-level) ---------

    def _update_completeness_tracker(self, ch: str) -> None:
        """Maintain brace depth/string status to detect whole-JSON completeness."""
        if self.lex_in_string:
            if self.lex_escape_next:
                self.lex_escape_next = False
            elif ch == '\\':
                self.lex_escape_next = True
            elif ch == '"':
                self.lex_in_string = False
        else:
            if ch == '"':
                self.lex_in_string = True
            elif ch == '{':
                self.brace_depth += 1
                self.seen_opening = True
            elif ch == '}':
                if self.brace_depth > 0:
                    self.brace_depth -= 1

        self._is_complete_candidate = (
            self.seen_opening and
            self.brace_depth == 0 and
            not self.lex_in_string
        )

    # --------- Key/value streaming state machine ---------

    def _process_character_state_machine(self, ch: str) -> None:
        """
        Partial-mode machine for the outermost object with a single streamed key/value.
        We surface at most the first key/value pair partially; once the whole JSON is
        complete, the final json.loads returns the entire object with all pairs.
        """
        # Skip whitespace in non-string states
        if self.parsing_state not in ("PARSING_KEY", "PARSING_STRING_VALUE") and ch.isspace():
            return

        if self.parsing_state == "START":
            if ch == '{':
                self.parsing_state = "IN_OBJECT"
                self.current_result = {}

        elif self.parsing_state == "IN_OBJECT":
            if ch == '"':
                self.parsing_state = "PARSING_KEY"
                self.current_key_parts = []
                self.kv_escape_next = False

        elif self.parsing_state == "PARSING_KEY":
            if self.kv_escape_next:
                self.current_key_parts.append(ch)
                self.kv_escape_next = False
            elif ch == '\\':
                self.current_key_parts.append(ch)
                self.kv_escape_next = True
            elif ch == '"':
                self.current_key = ''.join(self.current_key_parts)
                self.parsing_state = "EXPECT_COLON"
            else:
                self.current_key_parts.append(ch)

        elif self.parsing_state == "EXPECT_COLON":
            if ch == ':':
                self.parsing_state = "EXPECT_VALUE"

        elif self.parsing_state == "EXPECT_VALUE":
            if ch == '"':
                # String value starts → type determined; surface key with ""
                self.parsing_state = "PARSING_STRING_VALUE"
                self.value_type_determined = True
                self.current_value_parts = []
                self._current_value_cache = ""
                self._current_value_cache_len = 0
                if self.current_key is not None:
                    self.current_result[self.current_key] = ""
            elif ch == '{':
                # Object value starts → type determined; surface key with {}
                self.parsing_state = "PARSING_OBJECT_VALUE"
                self.value_type_determined = True
                self.obj_depth = 1
                self.obj_in_string = False
                self.obj_escape_next = False
                if self.current_key is not None:
                    self.current_result[self.current_key] = {}

        elif self.parsing_state == "PARSING_STRING_VALUE":
            if self.kv_escape_next:
                self.current_value_parts.append(ch)
                self.kv_escape_next = False
            elif ch == '\\':
                self.current_value_parts.append(ch)
                self.kv_escape_next = True
            elif ch == '"':
                # String complete (we keep partial-mode result until full JSON completes)
                final_value = ''.join(self.current_value_parts)
                if self.current_key is not None:
                    self.current_result[self.current_key] = final_value
                self.parsing_state = "VALUE_COMPLETE"
            else:
                # Append; materialize lazily in get()
                self.current_value_parts.append(ch)

        elif self.parsing_state == "PARSING_OBJECT_VALUE":
            # Track braces within the object while respecting inner strings
            if self.obj_in_string:
                if self.obj_escape_next:
                    self.obj_escape_next = False
                elif ch == '\\':
                    self.obj_escape_next = True
                elif ch == '"':
                    self.obj_in_string = False
            else:
                if ch == '"':
                    self.obj_in_string = True
                elif ch == '{':
                    self.obj_depth += 1
                elif ch == '}':
                    self.obj_depth -= 1
                    if self.obj_depth == 0:
                        self.parsing_state = "VALUE_COMPLETE"
                # ignore other chars inside partial object for the streaming view

        elif self.parsing_state == "VALUE_COMPLETE":
            # We don't stream additional pairs in partial mode; we wait for full completion.
            pass

        elif self.parsing_state == "COMPLETE":
            # Nothing to do until new JSON appears.
            pass

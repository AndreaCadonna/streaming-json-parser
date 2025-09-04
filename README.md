# Streaming JSON Parser — README

## Overview

A single-file Python 3.11 implementation of a **Streaming JSON Parser** that incrementally processes JSON and returns a **partial view** during streaming—useful for simulating LLM-style outputs.

* Class: `StreamingJsonParser`
* Public API: `__init__()`, `consume(buffer: str)`, `get() -> dict`

## Key behavior (per spec)

* **No partial keys:** Keys appear **only after** the value type is known.
* **String values:** As soon as `"` after the colon is seen, surface the key with `""` and **stream partial content** without requiring the closing quote.
  Example: `{"foo": "bar` → `{"foo": "bar"}`.
* **Object values:** As soon as `{` after the colon is seen, surface the key with `{}` (we do **not** stream inner pairs); the full object appears when the entire JSON completes.
  Example: `{"meta": {` → `{"meta": {}}`.
* **Completion:** When the top-level JSON becomes complete (brace-balanced, not inside a string), `get()` returns the **fully parsed** object via `json.loads`.

## Performance

* `consume(chunk)`: **O(1)** (append + counters).
* `get()` incremental path: **O(ΔN)**, processing only **new** characters since the last call; true **O(1)** per char.
* On completion: a single **O(N)** join + **O(N)** `json.loads` (once per full JSON).
* Space: **O(N)** for buffered input + **O(k)** for the current partial value.

## Assumptions & scope

* Values are **strings or objects** (nested objects allowed).
* **No duplicate keys** and **no complex escape-sequence edge cases** expected; basic backslash handling is tolerated.
* Intermediate inputs may be **temporarily invalid**; final stream is valid JSON.

## Usage

```python
from streaming_json_parser import StreamingJsonParser

p = StreamingJsonParser()
p.consume('{"foo":')
print(p.get())          # {}
p.consume('"bar')
print(p.get())          # {"foo": "bar"}
p.consume('", "meta": {')
print(p.get())          # {"foo": "bar", "meta": {}}  (partial view)
p.consume('"a": "b"}}')
print(p.get())          # {"foo": "bar", "meta": {"a": "b"}}
```

## Minimal API

```python
class StreamingJsonParser:
    def consume(self, buffer: str) -> None: ...
    def get(self) -> dict: ...
```

## Tests (optional, local)

* Requires `pytest` (dev-only, not needed by the parser).
* Example tests included in `test_streaming_json_parser.py` (covers partial strings, object values, chunking, nested objects).
* Run:

```bash
python -m pip install pytest
pytest -q
```

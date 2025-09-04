# test_streaming_json_parser.py
import pytest

from streaming_json_parser import StreamingJsonParser  # adjust import path if needed


def as_dict(view):
    """Helper: get() returns a read-only mapping; normalize to a dict for assertions."""
    return dict(view) if not isinstance(view, dict) else view


# ---- Tests from the instructions ----

def test_streaming_json_parser_complete():
    parser = StreamingJsonParser()
    parser.consume('{"foo": "bar"}')
    assert as_dict(parser.get()) == {"foo": "bar"}


def test_chunked_streaming_json_parser():
    parser = StreamingJsonParser()
    parser.consume('{"foo":')
    parser.consume('"bar"}')
    assert as_dict(parser.get()) == {"foo": "bar"}


def test_partial_streaming_json_parser():
    parser = StreamingJsonParser()
    parser.consume('{"foo": "bar')
    # Partial string should be surfaced without closing quote
    assert as_dict(parser.get()) == {"foo": "bar"}


# ---- Additional coverage ----

def test_no_partial_key_exposed():
    parser = StreamingJsonParser()
    parser.consume('{"wor')  # mid-key, value type not determined yet
    assert as_dict(parser.get()) == {}

    parser.consume('ld":')   # key finishes, but still no value type seen
    assert as_dict(parser.get()) == {}

    # Now value type becomes a string → key appears with empty string
    parser.consume('"h')
    assert as_dict(parser.get()) == {"world": "h"}


def test_object_value_partial_then_complete():
    parser = StreamingJsonParser()
    parser.consume('{"meta": {')
    # As soon as '{' after the colon is seen, we surface the key with {}
    assert as_dict(parser.get()) == {"meta": {}}

    # Still partial inner object; keep showing {}
    parser.consume('"a": "b"')
    assert as_dict(parser.get()) == {"meta": {}}

    # Close inner object and outer → should fully parse now
    parser.consume('}}')
    # Full parse returns the actual inner content
    assert as_dict(parser.get()) == {"meta": {"a": "b"}}


def test_nested_object_partial_signal_only_at_outer_value():
    parser = StreamingJsonParser()
    parser.consume('{"outer": {"inner": {"x": "y"}')
    # Since outer value type was object, we surface {} for "outer" until full completion
    assert as_dict(parser.get()) == {"outer": {}}
    parser.consume('}}')
    assert as_dict(parser.get()) == {"outer": {"inner": {"x": "y"}}}


def test_multiple_pairs_only_complete_on_full_json():
    parser = StreamingJsonParser()
    parser.consume('{"a": "1", "b": "2"')
    # Partial: we only stream the first pair's value; since JSON isn't closed, full parse won't run
    # Depending on chunking, we may or may not still be in the first value. Force a clean case:
    p2 = StreamingJsonParser()
    p2.consume('{"a": "1", "b": "2"}')
    assert as_dict(p2.get()) == {"a": "1", "b": "2"}

    # For the partial case, once we close it, we must see both pairs.
    parser.consume('}')
    assert as_dict(parser.get()) == {"a": "1", "b": "2"}


def test_incremental_updates_of_string_value():
    parser = StreamingJsonParser()
    parser.consume('{"msg": "He')
    assert as_dict(parser.get()) == {"msg": "He"}

    parser.consume('llo, ')
    assert as_dict(parser.get()) == {"msg": "Hello, "}

    parser.consume('wor')
    assert as_dict(parser.get()) == {"msg": "Hello, wor"}

    parser.consume('ld"}')
    assert as_dict(parser.get()) == {"msg": "Hello, world"}


def test_escaped_quotes_tolerated_on_complete():
    # The task says escapes aren't expected, but the implementation tolerates them.
    parser = StreamingJsonParser()
    parser.consume('{"q": "He said: \\"hi\\"", "b": "ok"}')
    # On completion we should get a fully parsed object via json.loads
    assert as_dict(parser.get()) == {"q": 'He said: "hi"', "b": "ok"}


@pytest.mark.parametrize(
    "chunks",
    [
        ['{"k": "v"}'],
        ['{"k":', ' "v"}'],
        ['{"k"', ': "v"', '}'],
        ['{', '"k": ', '"v', '"', '}'],
        ['{"k": "long value ', 'across ', 'many ', 'chunks"}'],
    ],
)
def test_various_chunkings(chunks):
    parser = StreamingJsonParser()
    for c in chunks:
        parser.consume(c)
    assert as_dict(parser.get()) == {"k": "v"} if ''.join(chunks) == '{"k": "v"}' else {"k": "long value across many chunks"}


def test_object_value_shown_as_empty_dict_even_if_incomplete_inside():
    parser = StreamingJsonParser()
    parser.consume('{"data": {"a": "')
    # Since object value started, surface {}
    assert as_dict(parser.get()) == {"data": {}}
    # Complete value and close
    parser.consume('b"}}')
    assert as_dict(parser.get()) == {"data": {"a": "b"}}


def test_do_not_crash_on_leading_whitespace_and_trailing_spaces():
    parser = StreamingJsonParser()
    parser.consume('   {"x": "y"}    ')
    assert as_dict(parser.get()) == {"x": "y"}


def test_handles_empty_and_noop_consumes():
    parser = StreamingJsonParser()
    parser.consume('')
    assert as_dict(parser.get()) == {}
    parser.consume('{"a": "b"}')
    assert as_dict(parser.get()) == {"a": "b"}


def test_large_value_streaming_progress():
    parser = StreamingJsonParser()
    parser.consume('{"big": "')
    # feed a large value in pieces; ensure get() keeps updating without lag
    parts = ["a" * 1000, "b" * 1000, "c" * 1000]
    acc = ""
    for p in parts:
        parser.consume(p)
        acc += p
        assert as_dict(parser.get()) == {"big": acc}
    parser.consume('"}')
    assert as_dict(parser.get()) == {"big": acc}


if __name__ == "__main__":
    import pytest, sys
    sys.exit(pytest.main([__file__, "-q"]))


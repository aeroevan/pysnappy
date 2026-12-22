"""How the stream decoders build their output: growth, ownership and cleanup."""
import random
import struct
import tracemalloc

import pytest

import pysnappy
from pysnappy import SnappyError
from pysnappy.framing import (
    Compressor,
    Decompressor,
    HadoopCompressor,
    HadoopDecompressor,
)

CASES = {
    "framing2": (Compressor, Decompressor),
    "hadoop": (lambda: HadoopCompressor(buffer_size=1000), HadoopDecompressor),
}


@pytest.fixture(params=CASES.values(), ids=CASES.keys())
def codec(request):
    return request.param


def pieces(count, seed=0):
    """Chunks of very different sizes, some incompressible, some empty."""
    rng = random.Random(seed)
    for _ in range(count):
        n = rng.choice([0, 1, 2, 7, 100, 5000, 70000])
        yield rng.randbytes(n) if rng.random() < 0.5 else b"ab" * (n // 2)


@pytest.mark.parametrize("step", [1000, 65536, 10**9])
def test_many_chunks(codec, step):
    make_compressor, make_decompressor = codec
    parts = list(pieces(150))
    c, d = make_compressor(), make_decompressor()
    stream = b"".join(c.add_chunk(p) for p in parts)
    result = [d.decompress(stream[i:i + step]) for i in range(0, len(stream), step)]
    d.flush()
    assert all(type(r) is bytes for r in result)
    assert b"".join(result) == b"".join(parts)


def test_one_byte_output(codec):
    make_compressor, make_decompressor = codec
    # CPython shares one-byte and empty bytes objects; ours must not alter them.
    for value in range(256):
        data = bytes([value])
        assert make_decompressor().decompress(make_compressor().add_chunk(data)) == data
    assert [bytes([v])[0] for v in range(256)] == list(range(256))
    assert b"" == bytes()


def test_results_are_independent(codec):
    make_compressor, make_decompressor = codec
    c, d = make_compressor(), make_decompressor()
    parts = [bytes([i]) * 3000 for i in range(50)]
    results = [d.decompress(c.add_chunk(p)) for p in parts]
    assert results == parts
    assert {r: i for i, r in enumerate(results)}[parts[7]] == 7


def test_only_empty_subblocks():
    empty = pysnappy.compress(b"")
    one = pysnappy.compress(b"x")
    stream = struct.pack(">i", 1)
    for payload in (empty, empty, one):
        stream += struct.pack(">i", len(payload)) + payload
    assert HadoopDecompressor().decompress(stream) == b"x"


def test_output_is_freed_on_error(codec):
    make_compressor, make_decompressor = codec
    good = make_compressor().add_chunk(b"a" * 200000)
    # A reserved chunk for framing2; a negative block size for Hadoop.
    stream = good + (b"\x02\x00\x00\x00" if make_compressor is Compressor
                     else b"\xff" * 8)

    def fail():
        with pytest.raises(SnappyError):
            make_decompressor().decompress(stream)

    fail()
    tracemalloc.start()
    try:
        fail()
        before = tracemalloc.get_traced_memory()[0]
        for _ in range(50):
            fail()
        assert tracemalloc.get_traced_memory()[0] - before < 200000
    finally:
        tracemalloc.stop()


def test_result_has_no_slack(codec):
    make_compressor, make_decompressor = codec
    stream = b"".join(map(make_compressor().add_chunk, [b"a" * 60000] * 20))
    tracemalloc.start()
    try:
        result = make_decompressor().decompress(stream)
        assert tracemalloc.get_traced_memory()[0] < len(result) + 50000
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("decompressor, stream", [
    # Chunks that each declare far more output than their few bytes can hold.
    (Decompressor, b"\xff\x06\x00\x00sNaPpY"
     + (struct.pack("<LL", 8 << 8, 0) + b"\x80\x80\x04a") * 20000),
    (HadoopDecompressor, struct.pack(">i", 2**31 - 1)
     + (struct.pack(">i", 6) + b"\x80\x80\x80\x04ab") * 20000),
], ids=["framing2", "hadoop"])
def test_declared_sizes_are_not_trusted(decompressor, stream):
    tracemalloc.start()
    try:
        with pytest.raises(SnappyError):
            decompressor().decompress(stream)
        # One chunk's worth of output, not the sum of all the claims.
        assert tracemalloc.get_traced_memory()[1] < 10 * 2**20
    finally:
        tracemalloc.stop()

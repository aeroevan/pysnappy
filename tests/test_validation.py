"""Error types, argument checks, Hadoop block limits and bytes-like input."""
import array
import io
import struct
import subprocess
import sys

import pytest

import pysnappy
from pysnappy import SnappyError, cli
from pysnappy.core import stream_compress, stream_decompress
from pysnappy.framing import (
    Compressor,
    Decompressor,
    HadoopCompressor,
    HadoopDecompressor,
    RawCompressor,
    RawDecompressor,
)

IDENTIFIER = b"\xff\x06\x00\x00sNaPpY"
# Compressible, larger than both chunk limits, and a multiple of 8 so that it
# can be viewed as wider items.
DATA = bytes(range(256)) * 8 * 100

INPUT_TYPES = {
    "bytes": bytes,
    "bytearray": bytearray,
    "memoryview": memoryview,
    "memoryview-writable": lambda b: memoryview(bytearray(b)),
    "memoryview-readonly": lambda b: memoryview(bytearray(b)).toreadonly(),
    "memoryview-slice": lambda b: memoryview(b"xyz" + b + b"xyz")[3:3 + len(b)],
    "array-B": lambda b: array.array("B", b),
}


def _array_i(b):
    a = array.array("i")
    a.frombytes(b)
    return a


# These only hold whole items, so they are used where the length allows it.
WIDE_TYPES = {
    "array-i": _array_i,
    "memoryview-i": lambda b: memoryview(_array_i(b)),
    "memoryview-2d": lambda b: memoryview(b).cast("B", (len(b) // 4, 4)),
}

BAD_INPUTS = [None, "text", 5, 1.5, [1, 2], (1,), {1}, object(), io.BytesIO(b"x")]


class CodecCase:
    def __init__(self, compress, decompress):
        self.compress = compress
        self.decompress = decompress


CODECS = {
    "core-uncompress": CodecCase(pysnappy.compress, pysnappy.uncompress),
    "core-decompress": CodecCase(pysnappy.compress, pysnappy.decompress),
    "raw": CodecCase(
        lambda d: RawCompressor().compress(d),
        lambda d: RawDecompressor().decompress(d)),
    "framing2-add_chunk": CodecCase(
        lambda d: Compressor().add_chunk(d),
        lambda d: Decompressor().decompress(d)),
    "framing2-compress": CodecCase(
        lambda d: Compressor().compress(d),
        lambda d: Decompressor().decompress(d)),
    "framing2-stored": CodecCase(
        lambda d: Compressor().add_chunk(d, compress=False),
        lambda d: Decompressor().decompress(d)),
    "hadoop-add_chunk": CodecCase(
        lambda d: HadoopCompressor().add_chunk(d),
        lambda d: HadoopDecompressor().decompress(d)),
    "hadoop-compress": CodecCase(
        lambda d: HadoopCompressor().compress(d),
        lambda d: HadoopDecompressor().decompress(d)),
    "hadoop-single": CodecCase(
        lambda d: HadoopCompressor(single_subblock=True).add_chunk(d),
        lambda d: HadoopDecompressor().decompress(d)),
}


@pytest.fixture(params=CODECS.values(), ids=CODECS.keys())
def codec(request):
    return request.param


def _block(*parts, size=None):
    out = struct.pack(">i", sum(map(len, parts)) if size is None else size)
    for part in parts:
        compressed = pysnappy.compress(part)
        out += struct.pack(">i", len(compressed)) + compressed
    return out


class TestBytesLike:
    @pytest.mark.parametrize("wrap", INPUT_TYPES.values(), ids=INPUT_TYPES.keys())
    @pytest.mark.parametrize("data", [b"", b"abc", DATA], ids=["empty", "small", "large"])
    def test_matches_bytes(self, codec, wrap, data):
        expected = codec.compress(data)
        compressed = codec.compress(wrap(data))
        assert type(compressed) is bytes
        assert compressed == expected
        result = codec.decompress(wrap(compressed)) if compressed else b""
        assert type(result) is bytes
        assert result == data

    @pytest.mark.parametrize("wrap", WIDE_TYPES.values(), ids=WIDE_TYPES.keys())
    def test_wide_items_are_raw_bytes(self, codec, wrap):
        assert codec.compress(wrap(DATA)) == codec.compress(DATA)
        # Vary the content until the compressed form is a whole number of items.
        for n in range(1, 200):
            data = DATA[:n * 4] + bytes(n)
            compressed = codec.compress(data)
            if len(compressed) % 4 == 0:
                break
        else:
            pytest.fail("no input compressed to a multiple of 4 bytes")
        assert codec.decompress(wrap(compressed)) == data

    @pytest.mark.parametrize("wrap", [bytearray, lambda b: _array_i(b)],
                             ids=["bytearray", "array-i"])
    def test_empty_mutable(self, codec, wrap):
        assert codec.compress(wrap(b"")) == codec.compress(b"")

    @pytest.mark.parametrize(
        "decompressor", [Decompressor, HadoopDecompressor])
    def test_empty_input_to_stream_decompressors(self, decompressor):
        d = decompressor()
        for wrap in INPUT_TYPES.values():
            assert d.decompress(wrap(b"")) == b""
        d.flush()

    @pytest.mark.parametrize("bad", BAD_INPUTS, ids=lambda v: type(v).__name__)
    def test_other_types_rejected(self, codec, bad):
        if not (isinstance(bad, str) and codec.compress is pysnappy.compress):
            with pytest.raises(TypeError):
                codec.compress(bad)
        with pytest.raises(TypeError):
            codec.decompress(bad)

    def test_non_contiguous_rejected(self, codec):
        for func in (codec.compress, codec.decompress):
            with pytest.raises(BufferError):
                func(memoryview(b"abcdef")[::2])

    def test_released_view_rejected(self, codec):
        view = memoryview(b"abc")
        view.release()
        for func in (codec.compress, codec.decompress):
            with pytest.raises(ValueError):
                func(view)

    def test_rejected_input_leaves_stream_state_alone(self):
        c = Compressor()
        with pytest.raises(TypeError):
            c.add_chunk(None)
        # The identifier is still pending.
        compressed = c.add_chunk(b"abc")
        assert compressed.startswith(IDENTIFIER)
        d = Decompressor()
        assert d.decompress(compressed[:12]) == b""
        with pytest.raises(TypeError):
            d.decompress([1, 2, 3])
        assert d.decompress(compressed[12:]) == b"abc"

    def test_str_and_encoding(self):
        text = "caf\u00e9"
        assert pysnappy.uncompress(pysnappy.compress(text)) == text.encode()
        assert pysnappy.uncompress(
            pysnappy.compress(text, encoding="latin-1")) == text.encode("latin-1")
        assert pysnappy.uncompress(
            pysnappy.compress(text, "utf-16")) == text.encode("utf-16")

    def test_buffer_released_after_success(self, codec):
        # A bytearray refuses to be resized while an export is outstanding.
        data = bytearray(DATA)
        compressed = bytearray(codec.compress(data))
        data.append(0)
        codec.decompress(compressed)
        compressed.append(0)

    @pytest.mark.parametrize("decompress, garbage", [
        (pysnappy.uncompress, b"\xff" * 20),
        (pysnappy.uncompress, b"\x05\xff\xff"),
        (lambda d: RawDecompressor().decompress(d), b"\xff" * 20),
        (lambda d: Decompressor().decompress(d), b"\x00" * 20),
        (lambda d: HadoopDecompressor().decompress(d), b"\xff" * 20),
    ])
    def test_buffer_released_after_error(self, decompress, garbage):
        data = bytearray(garbage)
        with pytest.raises(SnappyError) as excinfo:
            decompress(data)
        # The traceback is still alive in excinfo here.
        data.append(0)
        assert excinfo.value is not None

    @pytest.mark.skipif(sys.version_info < (3, 12), reason="needs PEP 688")
    def test_export_held_until_the_call_is_done(self, codec):
        events = []

        class Exporter:
            def __init__(self, data):
                self.data = data

            def __buffer__(self, flags):
                events.append("get")
                return memoryview(self.data)

            def __release_buffer__(self, view):
                events.append("release")
                view.release()

        compressed = codec.compress(Exporter(DATA))
        assert compressed == codec.compress(DATA)
        assert codec.decompress(Exporter(compressed)) == DATA
        assert events == ["get", "release"] * 2


class TestSnappyError:
    def test_is_a_value_error(self):
        assert issubclass(SnappyError, ValueError)
        assert pysnappy.SnappyError is SnappyError

    @pytest.mark.parametrize("func, data, message", [
        (pysnappy.uncompress, b"", "Could not determine uncompressed length"),
        (pysnappy.decompress, b"\x05\xff\xff", "Could not uncompress"),
        (Decompressor().decompress, b"\x00" * 8, "Stream missing snappy identifier"),
        (Decompressor().decompress, b"\xff\x06\x00\x00sNaPpX",
         "Stream has invalid snappy identifier"),
        (Decompressor().decompress, IDENTIFIER + b"\x02\x00\x00\x00",
         "Stream received unskippable but unknown chunk: 2"),
        (Decompressor().decompress, IDENTIFIER + b"\x01\x00\x00\x00",
         "Chunk too small"),
        (Decompressor().decompress, IDENTIFIER + b"\x01\x05\x00\x00\x00\x00\x00\x00a",
         "crc mismatch"),
        (HadoopDecompressor().decompress, struct.pack(">i", -1), "Invalid block size"),
        (HadoopDecompressor().decompress, struct.pack(">ii", 1, -1) + b"x",
         "Invalid subblock size"),
    ])
    def test_corrupt_input(self, func, data, message):
        with pytest.raises(SnappyError, match=message):
            func(data)

    @pytest.mark.parametrize("make", [Decompressor, HadoopDecompressor])
    def test_truncated(self, make):
        d = make()
        d.decompress(b"\xff\x06" if make is Decompressor else b"\x00")
        with pytest.raises(SnappyError, match="Chunk truncated"):
            d.flush()


class Untouchable:
    """A file object that fails the test if it is used at all."""

    def read(self, *args):
        pytest.fail("input was read")

    def write(self, *args):
        pytest.fail("output was written")


class TestArguments:
    @pytest.mark.parametrize("func", [stream_compress, stream_decompress])
    @pytest.mark.parametrize("framing", ["", "Hadoop", "framing", "raw", None, b"hadoop"])
    def test_unknown_framing(self, func, framing):
        with pytest.raises(ValueError, match="framing"):
            func(Untouchable(), Untouchable(), framing)

    @pytest.mark.parametrize("func", [stream_compress, stream_decompress])
    @pytest.mark.parametrize("framing", ["framing2", "hadoop"])
    @pytest.mark.parametrize("bs", [0, -1])
    def test_bad_bs(self, func, framing, bs):
        with pytest.raises(ValueError, match="bs"):
            func(Untouchable(), Untouchable(), framing, bs)

    @pytest.mark.parametrize("framing", ["framing2", "hadoop"])
    def test_bs_of_one(self, framing):
        compressed, out = io.BytesIO(), io.BytesIO()
        stream_compress(io.BytesIO(b"abc"), compressed, framing, bs=1)
        compressed.seek(0)
        stream_decompress(compressed, out, framing, bs=1)
        assert out.getvalue() == b"abc"

    @pytest.mark.parametrize("single", [False, True])
    @pytest.mark.parametrize("size", [0, -1])
    def test_bad_hadoop_buffer_size(self, size, single):
        with pytest.raises(ValueError, match="buffer_size"):
            HadoopCompressor(size)
        with pytest.raises(ValueError, match="buffer_size"):
            HadoopCompressor(buffer_size=size, single_subblock=single)

    def test_hadoop_buffer_size_of_one(self):
        compressed = HadoopCompressor(buffer_size=1).add_chunk(b"abc")
        assert compressed == _block(b"a") + _block(b"b") + _block(b"c")
        assert HadoopDecompressor().decompress(compressed) == b"abc"

    @pytest.mark.parametrize("mode", ["-c", "-d"])
    @pytest.mark.parametrize("size", ["0", "-1", "x", "1.5", "2147483648"])
    def test_cli_bad_bytesize(self, tmp_path, capsys, mode, size):
        src, dst = tmp_path / "in", tmp_path / "out"
        src.write_bytes(b"abc")
        dst.write_bytes(b"precious")
        with pytest.raises(SystemExit) as excinfo:
            cli.main([mode, "-f", str(src), "-o", str(dst), f"--bytesize={size}"])
        assert excinfo.value.code == 2
        assert "-b/--bytesize" in capsys.readouterr().err
        assert dst.read_bytes() == b"precious"

    def test_cli_bad_bytesize_exit_status(self, tmp_path):
        dst = tmp_path / "out"
        proc = subprocess.run(
            [sys.executable, "-m", "pysnappy.cli", "-c", "-b", "0", "-o", str(dst)],
            input=b"abc", capture_output=True, timeout=60)
        assert proc.returncode == 2
        assert b"Traceback" not in proc.stderr
        assert not dst.exists()

    def test_cli_small_bytesize(self, tmp_path):
        src, mid, dst = (tmp_path / n for n in ("in", "mid", "out"))
        src.write_bytes(b"abcdef")
        assert cli.main(["-c", "-b", "1", "-f", str(src), "-o", str(mid)]) == 0
        assert cli.main(["-d", "-b", "1", "-f", str(mid), "-o", str(dst)]) == 0
        assert dst.read_bytes() == b"abcdef"


class TestHadoopBlockLimit:
    @pytest.mark.parametrize("stream", [
        _block(b"a" * 11, size=10),
        # Each subblock fits the block on its own, but together they do not.
        _block(b"a" * 6, b"b" * 5, size=10),
        _block(b"a" * 9, b"b" * 2, size=10),
        _block(b"ok") + _block(b"a" * 11, size=10),
    ])
    def test_oversized_subblock(self, stream):
        with pytest.raises(SnappyError, match="too large"):
            HadoopDecompressor().decompress(stream)

    def test_rejected_before_allocating(self):
        # A subblock that declares 4 GiB - 1 of output for a 10-byte block.
        payload = b"\xff\xff\xff\xff\x0f" + b"\x00" * 4
        stream = struct.pack(">ii", 10, len(payload)) + payload
        with pytest.raises(SnappyError, match="too large"):
            HadoopDecompressor().decompress(stream)

    @pytest.mark.parametrize("step", [1, 10**6])
    def test_exact_fit_still_decodes(self, step):
        parts = (b"a" * 5, b"", b"b" * 4, b"c")
        empty = _block()
        stream = empty + _block(*parts) + empty + _block(b"z")
        d = HadoopDecompressor()
        result = b"".join(
            d.decompress(stream[i:i + step]) for i in range(0, len(stream), step))
        d.flush()
        assert result == b"".join(parts) + b"z"

import importlib.util
import io
import struct
from pathlib import Path

import pytest

import pysnappy
from pysnappy import cli
from pysnappy.core import stream_compress, stream_decompress
from pysnappy.crc32c import masked_crc32c
from pysnappy.framing import (
    Compressor,
    Decompressor,
    HadoopCompressor,
    HadoopDecompressor,
    RawCompressor,
    RawDecompressor,
)

DATA_DIR = Path(__file__).parent


@pytest.fixture
def uncompressed():
    return (DATA_DIR / "iris.csv").read_bytes()


class TestRaw:
    def test_roundtrip(self, uncompressed):
        assert pysnappy.uncompress(pysnappy.compress(uncompressed)) == uncompressed

    def test_framed_roundtrip(self, uncompressed):
        c = RawCompressor()
        compressed = c.compress(uncompressed)
        c.flush()
        d = RawDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == uncompressed


class TestHadoop:
    def test_roundtrip(self, uncompressed):
        c = HadoopCompressor()
        compressed = c.compress(uncompressed)
        c.flush()
        d = HadoopDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == uncompressed

    def test_roundtrip_multi_buffer(self, uncompressed):
        # Default HadoopCompressor buffer is 131072 bytes; force several
        # buffer-spanning chunks to exercise the multi-buffer branch.
        data = uncompressed * 256
        assert len(data) > 131072
        c = HadoopCompressor()
        compressed = c.compress(data)
        c.flush()
        d = HadoopDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == data

    def test_roundtrip_single_subblock(self, uncompressed):
        data = uncompressed * 256
        c = HadoopCompressor(single_subblock=True)
        compressed = c.compress(data)
        c.flush()
        # Cross-decode: single-subblock output must be readable by the same
        # decompressor that handles the multi-subblock variant.
        d = HadoopDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == data

    def test_single_subblock_emits_one_subblock(self, uncompressed):
        # Sanity-check the on-wire shape: 4-byte block size + 4-byte subblock
        # size + compressed payload, with no further subblocks.
        data = uncompressed * 256
        compressed = HadoopCompressor(single_subblock=True).compress(data)
        block_size = struct.unpack(">i", compressed[:4])[0]
        sub_size = struct.unpack(">i", compressed[4:8])[0]
        assert block_size == len(data)
        assert len(compressed) == 8 + sub_size


def _hadoop_block(*parts, size=None):
    """Hand-build one Hadoop block with one subblock per part, the shape
    BlockCompressorStream emits and HadoopCompressor never does."""
    out = struct.pack(">i", sum(map(len, parts)) if size is None else size)
    for part in parts:
        compressed = pysnappy.compress(part)
        out += struct.pack(">i", len(compressed)) + compressed
    return out


class TestHadoopDecoding:
    PARTS = (b"a" * 100, b"b" * 200, b"c" * 50)

    @pytest.mark.parametrize("step", [1, 7, 10**6])
    def test_multi_subblock_blocks(self, step):
        stream = _hadoop_block(*self.PARTS) + _hadoop_block(*self.PARTS[::-1])
        d = HadoopDecompressor()
        result = b"".join(
            d.decompress(stream[i:i + step]) for i in range(0, len(stream), step)
        )
        d.flush()
        assert result == b"".join(self.PARTS + self.PARTS[::-1])

    def test_empty_blocks(self):
        empty = struct.pack(">i", 0)
        d = HadoopDecompressor()
        assert d.decompress(empty) == b""
        d.flush()
        assert d.decompress(_hadoop_block(b"abc") + empty) == b"abc"
        d.flush()

    def test_every_truncation_is_detected(self):
        stream = _hadoop_block(*self.PARTS)
        for end in range(1, len(stream)):
            d = HadoopDecompressor()
            d.decompress(stream[:end])
            with pytest.raises(Exception, match="Chunk truncated"):
                d.flush()

    def test_negative_sizes(self):
        with pytest.raises(Exception, match="Invalid block size"):
            HadoopDecompressor().decompress(struct.pack(">i", -5))
        with pytest.raises(Exception, match="Invalid subblock size"):
            HadoopDecompressor().decompress(struct.pack(">ii", 100, -2) + b"x" * 20)


class TestStreams:
    @pytest.mark.parametrize("framing", ["framing2", "hadoop"])
    def test_roundtrip_and_truncation(self, uncompressed, framing):
        data = uncompressed * 256
        compressed = io.BytesIO()
        stream_compress(io.BytesIO(data), compressed, framing)
        out = io.BytesIO()
        stream_decompress(io.BytesIO(compressed.getvalue()), out, framing)
        assert out.getvalue() == data
        with pytest.raises(Exception, match="Chunk truncated"):
            stream_decompress(
                io.BytesIO(compressed.getvalue()[:-10]), io.BytesIO(), framing)

    def test_cli_rejects_truncated_input(self, uncompressed, tmp_path):
        src = tmp_path / "in.sz"
        src.write_bytes(Compressor().compress(uncompressed)[:-1])
        with pytest.raises(Exception, match="Chunk truncated"):
            cli.main(["-d", "-f", str(src), "-o", str(tmp_path / "out")])


class TestFraming2:
    IDENTIFIER = b"\xff\x06\x00\x00sNaPpY"

    @pytest.mark.parametrize("chunk_type", [0, 1])
    @pytest.mark.parametrize("size", [0, 1, 3])
    def test_chunk_too_small_for_crc(self, chunk_type, size):
        header = struct.pack("<L", chunk_type + (size << 8))
        with pytest.raises(Exception, match="Chunk too small"):
            Decompressor().decompress(self.IDENTIFIER + header + b"x" * 16)

    @pytest.mark.parametrize("chunk_type", [0, 1])
    def test_chunk_size_limit(self, chunk_type):
        def stream(n):
            data = b"a" * n
            payload = data if chunk_type else pysnappy.compress(data)
            return self.IDENTIFIER + struct.pack(
                "<LL", chunk_type + ((len(payload) + 4) << 8), masked_crc32c(data)
            ) + payload

        assert Decompressor().decompress(stream(65536)) == b"a" * 65536
        with pytest.raises(Exception, match="too large"):
            Decompressor().decompress(stream(65537))

    def test_roundtrip(self, uncompressed):
        c = Compressor()
        compressed = c.compress(uncompressed)
        c.flush()
        d = Decompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == uncompressed


@pytest.mark.skipif(
    importlib.util.find_spec("snappy") is None,
    reason="python-snappy not installed",
)
class TestPythonSnappyInterop:
    """Cross-compatibility round trips with python-snappy (which delegates
    to cramjam). Catches on-wire drift between the two implementations."""

    def test_raw_pysnappy_to_snappy(self, uncompressed):
        import snappy

        assert snappy.decompress(pysnappy.compress(uncompressed)) == uncompressed

    def test_raw_snappy_to_pysnappy(self, uncompressed):
        import snappy

        assert pysnappy.uncompress(snappy.compress(uncompressed)) == uncompressed

    def test_framing2_pysnappy_to_snappy(self, uncompressed):
        import snappy

        c = Compressor()
        compressed = c.compress(uncompressed)
        c.flush()
        d = snappy.StreamDecompressor()
        result = d.decompress(compressed) + d.flush()
        assert result == uncompressed

    def test_framing2_snappy_to_pysnappy(self, uncompressed):
        import snappy

        c = snappy.StreamCompressor()
        compressed = c.add_chunk(uncompressed)
        d = Decompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == uncompressed

    def test_framing2_pysnappy_to_snappy_multi_buffer(self, uncompressed):
        import snappy

        data = uncompressed * 256
        c = Compressor()
        compressed = c.compress(data)
        c.flush()
        d = snappy.StreamDecompressor()
        result = d.decompress(compressed) + d.flush()
        assert result == data

    def test_framing2_snappy_to_pysnappy_multi_buffer(self, uncompressed):
        import snappy

        data = uncompressed * 256
        c = snappy.StreamCompressor()
        compressed = c.add_chunk(data)
        d = Decompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == data

    def test_hadoop_pysnappy_to_snappy(self, uncompressed):
        import snappy

        c = HadoopCompressor()
        compressed = c.compress(uncompressed)
        c.flush()
        d = snappy.HadoopStreamDecompressor()
        result = d.decompress(compressed) + d.flush()
        assert result == uncompressed

    def test_hadoop_snappy_to_pysnappy(self, uncompressed):
        import snappy

        c = snappy.HadoopStreamCompressor()
        compressed = c.add_chunk(uncompressed)
        d = HadoopDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == uncompressed

    def test_hadoop_pysnappy_to_snappy_multi_buffer(self, uncompressed):
        import snappy

        # Input larger than buffer_size becomes several single-subblock
        # blocks, which python-snappy can read.
        data = uncompressed * 256
        c = HadoopCompressor()
        compressed = c.compress(data)
        c.flush()
        d = snappy.HadoopStreamDecompressor()
        result = d.decompress(compressed) + d.flush()
        assert result == data

    def test_hadoop_snappy_to_pysnappy_multi_buffer(self, uncompressed):
        import snappy

        data = uncompressed * 256
        c = snappy.HadoopStreamCompressor()
        compressed = c.add_chunk(data)
        d = HadoopDecompressor()
        result = d.decompress(compressed)
        d.flush()
        assert result == data

    def test_hadoop_single_subblock_pysnappy_to_snappy(self, uncompressed):
        import snappy

        data = uncompressed * 256
        c = HadoopCompressor(single_subblock=True)
        compressed = c.compress(data)
        c.flush()
        d = snappy.HadoopStreamDecompressor()
        result = d.decompress(compressed) + d.flush()
        assert result == data

You probably want python-snappy

## Hadoop framing compatibility

There is one case where you might prefer this library: reading Hadoop
snappy streams.

The Hadoop snappy format allows a "block" to contain one or more
subblocks. Real Hadoop writers (`BlockCompressorStream`) emit
multi-subblock blocks when an input exceeds the configured buffer size.

- pysnappy's `HadoopDecompressor` handles both single-subblock and
  multi-subblock blocks.
- python-snappy's `HadoopStreamDecompressor` only handles
  single-subblock blocks; on multi-subblock input it silently returns
  the first subblock and stashes the rest in an internal buffer that is
  never surfaced. Data loss with no error.

For the encoder, pysnappy splits input into blocks of at most
`buffer_size` bytes by default, each holding a single subblock. Pass
`single_subblock=True` to the `HadoopCompressor` constructor to emit one
block (with one subblock) per call regardless of input size, which is
byte-shape-compatible with python-snappy's encoder and slightly faster.

## Input types and errors

Everything that takes `bytes` also takes any other C-contiguous bytes-like
object (`bytearray`, `memoryview`, `array.array`, ...), read as raw bytes; the
result is always `bytes`. Do not modify a mutable buffer from another thread
while it is being compressed: the GIL is released, so the output could be corrupt.

Corrupt or truncated data raises `pysnappy.SnappyError`, a subclass of
`ValueError`.

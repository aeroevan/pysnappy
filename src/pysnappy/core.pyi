from typing import Literal, Protocol

# Type checkers bundle typing_extensions, so this is not a runtime dependency.
# collections.abc.Buffer would need Python 3.12.
from typing_extensions import Buffer

class _Reader(Protocol):
    def read(self, size: int, /) -> bytes: ...

class _Writer(Protocol):
    def write(self, data: bytes, /) -> object: ...

def compress(data: str | Buffer, encoding: str = "utf-8") -> bytes: ...
def uncompress(data: Buffer) -> bytes: ...
def decompress(data: Buffer) -> bytes: ...
def stream_compress(
    fh_in: _Reader,
    fh_out: _Writer,
    framing: Literal["framing2", "hadoop"],
    bs: int = 65536,
) -> None: ...
def stream_decompress(
    fh_in: _Reader,
    fh_out: _Writer,
    framing: Literal["framing2", "hadoop"],
    bs: int = 65536,
) -> None: ...

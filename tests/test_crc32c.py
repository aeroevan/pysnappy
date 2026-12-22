import random

import pytest

from pysnappy.crc32c import _have_hw_crc32c, _masked_crc32c_table, masked_crc32c


def mask(crc):
    return (((crc >> 15) | (crc << 17)) + 0xA282EAD8) & 0xFFFFFFFF


IMPLEMENTATIONS = [masked_crc32c, _masked_crc32c_table]


# The 32-byte vectors are from RFC 3720, appendix B.4.
@pytest.mark.parametrize("implementation", IMPLEMENTATIONS)
@pytest.mark.parametrize(
    "data, crc",
    [
        (b"", 0),
        (b"123456789", 0xE3069283),
        (b"\x00" * 32, 0x8A9136AA),
        (b"\xff" * 32, 0x62A8AB43),
        (bytes(range(32)), 0x46DD794E),
        (bytes(reversed(range(32))), 0x113FDB5C),
    ],
)
def test_known_vectors(implementation, data, crc):
    assert implementation(data) == mask(crc)


def test_have_hw_is_bool():
    assert isinstance(_have_hw_crc32c(), bool)


@pytest.mark.skipif(not _have_hw_crc32c(), reason="no hardware CRC32C on this machine")
class TestHardwareMatchesTable:
    @pytest.mark.parametrize("fill", [b"\x00", b"\x7f", b"\x80", b"\xff"])
    def test_constant_content(self, fill):
        for n in range(300):
            data = fill * n
            assert masked_crc32c(data) == _masked_crc32c_table(data), n

    def test_random_content(self):
        rng = random.Random(0)
        for n in range(600):
            data = rng.randbytes(n)
            assert masked_crc32c(data) == _masked_crc32c_table(data), n

    @pytest.mark.parametrize("n", [65535, 65536, 65537, (1 << 20) + 13])
    def test_large(self, n):
        data = random.Random(n).randbytes(n)
        assert masked_crc32c(data) == _masked_crc32c_table(data)

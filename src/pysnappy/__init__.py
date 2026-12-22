#!/usr/bin/env python
from pysnappy._errors import SnappyError
from pysnappy.core import compress, decompress, uncompress

__all__ = ["SnappyError", "compress", "decompress", "uncompress"]

from cpython cimport bool
from pysnappy.core cimport _Output

cdef class RawDecompressor:
    cpdef bytes decompress(self, data)
    cpdef flush(self)

cdef class RawCompressor:
    cpdef bytes compress(self, data)
    cpdef flush(self)

cdef class HadoopDecompressor:
    cdef bytearray _buf
    cdef Py_ssize_t _buf_pos
    cdef int _block_size
    cdef int _block_read
    cdef int _subblock_size

    cpdef bytes decompress(self, data)

    cdef Py_ssize_t _expected_output(self) noexcept

    cdef bint _decompress_block(self, _Output output) except -1

    cdef bint _decompress_subblock(self, _Output output) except -1

    cpdef flush(self)


cdef class HadoopCompressor:
    cdef int _buffer_size
    cdef bint _single_subblock
    cdef bytearray _buf

    cdef bytes _add_single_subblock(self, data)

    cpdef bytes add_chunk(self, data)

    cpdef bytes compress(self, data)

    cpdef flush(self)


cdef class Decompressor:
    cdef bytearray _buf
    cdef bint _header_found

    cpdef bytes decompress(self, data)

    cpdef flush(self)

cdef class Compressor:
    cdef bint _header_chunk_written

    cdef bytes _add_buf(self, const char* src, Py_ssize_t n, compress)

    cpdef bytes add_chunk(self, data, compress=?)

    cpdef bytes compress(self, data)

    cpdef flush(self, mode=?)

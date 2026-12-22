# cython: profile=False
cimport cython
from cpython.buffer cimport (
    PyBUF_SIMPLE,
    PyBuffer_Release,
    PyObject_GetBuffer,
)
from cpython.bytes cimport (
    PyBytes_AS_STRING,
    PyBytes_AsString,
    PyBytes_FromStringAndSize,
    _PyBytes_Resize,
)
from cpython.object cimport PyObject
from cpython.ref cimport Py_INCREF, Py_XDECREF
from cpython.bytearray cimport (
    PyByteArray_AS_STRING,
    PyByteArray_GET_SIZE,
    PyByteArray_Resize,
)
from libc.string cimport memcpy
from pysnappy.snappy cimport (
    snappy_compress,
    snappy_uncompress,
    snappy_uncompressed_length,
    snappy_max_compressed_length,
    snappy_status,
)
from pysnappy.framing cimport Compressor, Decompressor
from pysnappy.framing cimport HadoopCompressor, HadoopDecompressor

from pysnappy._errors import SnappyError


cdef extern from "Python.h":
    const Py_ssize_t PY_SSIZE_T_MAX


@cython.final
cdef class _Output:
    """Decoded output, built directly in the bytes object that is returned.

    `_obj` is a bytes object that nothing else references until `finish`, which
    is what makes it legal to write to and resize. Freed on dealloc, so callers
    need no cleanup when they raise.

    Set `expected` to the total size, if known, before the first `reserve`. It
    is only a hint, but getting it right matters: growing and trimming a large
    object makes malloc return and re-fault its pages on every call, which costs
    more than the copy this class avoids."""

    def __cinit__(self):
        self._obj = NULL
        self._cap = 0
        self.size = 0
        self.expected = 0

    def __dealloc__(self):
        Py_XDECREF(self._obj)

    cdef char* reserve(self, Py_ssize_t n) except NULL:
        """Make room for `n` more bytes and return where they go. The caller
        adds what it wrote to `size`. Invalidates earlier pointers."""
        cdef Py_ssize_t need
        cdef Py_ssize_t cap
        cdef object fresh
        if n < 0 or n > PY_SSIZE_T_MAX - self.size:
            raise MemoryError()
        need = self.size + n
        if self._obj == NULL:
            cap = max(need, self.expected, 1)
            fresh = PyBytes_FromStringAndSize(NULL, cap)
            Py_INCREF(fresh)
            self._obj = <PyObject*>fresh
            self._cap = cap
        elif need > self._cap:
            cap = self._cap
            cap = cap + (cap >> 1) if cap <= PY_SSIZE_T_MAX // 2 else need
            if cap < need:
                cap = need
            # On failure this frees the object and sets _obj to NULL.
            _PyBytes_Resize(&self._obj, cap)
            self._cap = cap
        return PyBytes_AS_STRING(<object>self._obj) + self.size

    cdef bytes finish(self):
        """Return the output. The object must not be used afterwards."""
        cdef bytes result
        if self.size == 0:
            return b""
        if self.size != self._cap:
            _PyBytes_Resize(&self._obj, self.size)
            self._cap = self.size
        result = <bytes>self._obj
        Py_XDECREF(self._obj)
        self._obj = NULL
        return result


cdef size_t _raw_compress(
    const char* src, size_t n, char* dst, size_t cap
) except? 0:
    cdef size_t out_len = cap
    cdef snappy_status status
    with nogil:
        status = snappy_compress(src, n, dst, &out_len)
    if status != 0:
        raise SnappyError("Could not compress")
    return out_len


cdef void _raw_uncompress(
    const char* src, size_t n, char* dst, size_t cap
) except *:
    cdef size_t out_len = cap
    cdef snappy_status status
    with nogil:
        status = snappy_uncompress(src, n, dst, &out_len)
    if status != 0:
        raise SnappyError("Could not uncompress")


cdef size_t _max_compressed_len(size_t n) noexcept nogil:
    return snappy_max_compressed_length(n)


cdef Py_ssize_t _plausible_uncompressed_len(
    const char* src, size_t n
) noexcept nogil:
    """The uncompressed size `src` declares, or -1 if it is corrupt.

    For sizing buffers ahead of decoding, so a size that `n` bytes could not
    really produce counts as corrupt: Snappy's densest element is a 3-byte copy
    that yields 64 bytes."""
    cdef size_t length
    if snappy_uncompressed_length(src, n, &length) != 0 or length // 22 > n:
        return -1
    return <Py_ssize_t>length


cdef bytes _compress_buf(const char* src, size_t n):
    cdef size_t cap = snappy_max_compressed_length(n)
    cdef bytes result = PyBytes_FromStringAndSize(NULL, <Py_ssize_t>cap)
    cdef size_t out_len = _raw_compress(src, n, PyBytes_AsString(result), cap)
    if out_len == cap:
        return result
    return result[:out_len]


cdef bytes _uncompress_buf(const char* src, size_t n):
    cdef size_t cap
    cdef snappy_status status = snappy_uncompressed_length(src, n, &cap)
    if status != 0:
        raise SnappyError("Could not determine uncompressed length")
    cdef bytes result = PyBytes_FromStringAndSize(NULL, <Py_ssize_t>cap)
    _raw_uncompress(src, n, PyBytes_AsString(result), cap)
    return result


cdef Py_ssize_t _compress_append(
    const char* src, size_t n, bytearray dst
) except -1:
    """Snappy-compress `src` and append to `dst`. Returns bytes appended."""
    cdef Py_ssize_t old_size = PyByteArray_GET_SIZE(dst)
    cdef size_t cap = snappy_max_compressed_length(n)
    if PyByteArray_Resize(dst, old_size + <Py_ssize_t>cap) != 0:
        raise MemoryError()
    cdef char* dst_ptr = PyByteArray_AS_STRING(dst) + old_size
    cdef size_t out_len = _raw_compress(src, n, dst_ptr, cap)
    if PyByteArray_Resize(dst, old_size + <Py_ssize_t>out_len) != 0:
        raise MemoryError()
    return <Py_ssize_t>out_len


cdef Py_ssize_t _uncompress_append(
    const char* src, size_t n, _Output dst, size_t max_len=0
) except -1:
    """Snappy-uncompress `src` and append to `dst`. Returns bytes appended.

    A nonzero `max_len` rejects data declaring a larger uncompressed size,
    before anything is allocated for it."""
    cdef size_t cap
    cdef snappy_status status = snappy_uncompressed_length(src, n, &cap)
    if status != 0:
        raise SnappyError("Could not determine uncompressed length")
    if max_len and cap > max_len:
        raise SnappyError("Uncompressed chunk too large")
    _raw_uncompress(src, n, dst.reserve(<Py_ssize_t>cap), cap)
    dst.size += <Py_ssize_t>cap
    return <Py_ssize_t>cap


# Input is taken through the buffer protocol as raw bytes. The export is held
# for as long as the raw pointer is in use: it keeps a mutable owner (such as a
# bytearray) from being resized while the GIL is released. Acquiring it raises
# TypeError for None, str and anything else that is not bytes-like.

cdef bytes _compress_object(data):
    """Snappy-compress a bytes-like object. Unlike `compress`, rejects str."""
    cdef Py_buffer view
    PyObject_GetBuffer(data, &view, PyBUF_SIMPLE)
    try:
        return _compress_buf(<const char*>view.buf, <size_t>view.len)
    finally:
        PyBuffer_Release(&view)


cdef int _append_object(bytearray dst, data) except -1:
    """Append the raw bytes of a bytes-like object to `dst`."""
    cdef Py_buffer view
    cdef Py_ssize_t old_size
    PyObject_GetBuffer(data, &view, PyBUF_SIMPLE)
    try:
        if view.len > 0:
            old_size = PyByteArray_GET_SIZE(dst)
            if PyByteArray_Resize(dst, old_size + view.len) != 0:
                raise MemoryError()
            memcpy(
                PyByteArray_AS_STRING(dst) + old_size,
                view.buf,
                <size_t>view.len,
            )
    finally:
        PyBuffer_Release(&view)
    return 0


cpdef bytes compress(data, encoding="utf-8"):
    if isinstance(data, str):
        data = (<str>data).encode(encoding)
    return _compress_object(data)


cpdef bytes uncompress(data):
    cdef Py_buffer view
    cdef bytes buf
    if isinstance(data, bytes):
        buf = data
    else:
        # snappy_uncompress reads the length header again after checking it
        # against the output size, so if another thread changed the input
        # meanwhile it could write out of bounds. Work on a private copy.
        PyObject_GetBuffer(data, &view, PyBUF_SIMPLE)
        try:
            buf = PyBytes_FromStringAndSize(<const char*>view.buf, view.len)
        finally:
            PyBuffer_Release(&view)
    return _uncompress_buf(PyBytes_AsString(buf), <size_t>len(buf))


cpdef bytes decompress(data):
    return uncompress(data)


cdef int _check_stream_args(framing, int bs) except -1:
    if framing != "framing2" and framing != "hadoop":
        raise ValueError(
            "framing must be 'framing2' or 'hadoop', not %r" % (framing,))
    if bs < 1:
        raise ValueError("bs must be >= 1")
    return 0


cpdef void stream_compress(fh_in, fh_out, framing, int bs=65536):
    _check_stream_args(framing, bs)
    if framing == "framing2":
        compressor = Compressor()
    else:
        compressor = HadoopCompressor()

    while True:
        buf = fh_in.read(bs)
        if buf:
            buf = compressor.add_chunk(buf)
        else:
            break
        if buf:
            fh_out.write(buf)


cpdef void stream_decompress(fh_in, fh_out, framing, int bs=65536):
    _check_stream_args(framing, bs)
    if framing == "framing2":
        decompressor = Decompressor()
    else:
        decompressor = HadoopDecompressor()

    while True:
        buf = fh_in.read(bs)
        if buf:
            buf = decompressor.decompress(buf)
        else:
            break
        if buf:
            fh_out.write(buf)
    # Raises if the input ended partway through a chunk or block.
    decompressor.flush()

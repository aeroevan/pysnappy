from cpython.object cimport PyObject

cdef class _Output:
    cdef PyObject* _obj
    cdef Py_ssize_t _cap
    cdef Py_ssize_t size
    cdef Py_ssize_t expected

    cdef char* reserve(self, Py_ssize_t n) except NULL
    cdef bytes finish(self)

cpdef bytes uncompress(data)
cpdef bytes decompress(data)
cpdef bytes compress(data, encoding=*)

cdef bytes _compress_object(data)
cdef int _append_object(bytearray dst, data) except -1
cdef bytes _compress_buf(const char* src, size_t n)
cdef bytes _uncompress_buf(const char* src, size_t n)
cdef Py_ssize_t _compress_append(const char* src, size_t n, bytearray dst) except -1
cdef Py_ssize_t _uncompress_append(const char* src, size_t n, _Output dst, size_t max_len=*) except -1
cdef size_t _raw_compress(const char* src, size_t n, char* dst, size_t cap) except? 0
cdef void _raw_uncompress(const char* src, size_t n, char* dst, size_t cap) except *
cdef size_t _max_compressed_len(size_t n) noexcept nogil
cdef Py_ssize_t _plausible_uncompressed_len(const char* src, size_t n) noexcept nogil

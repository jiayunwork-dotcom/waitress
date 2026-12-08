##############################################################################
#
# Copyright (c) 2001-2004 Zope Foundation and Contributors.
# All Rights Reserved.
#
# This software is subject to the provisions of the Zope Public License,
# Version 2.1 (ZPL).  A copy of the ZPL should accompany this distribution.
# THIS SOFTWARE IS PROVIDED "AS IS" AND ANY AND ALL EXPRESS OR IMPLIED
# WARRANTIES ARE DISCLAIMED, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF TITLE, MERCHANTABILITY, AGAINST INFRINGEMENT, AND FITNESS
# FOR A PARTICULAR PURPOSE.
#
##############################################################################
"""Buffers
"""
from io import BytesIO
import threading

# copy_bytes controls the size of temp. strings for shuffling data around.
COPY_BYTES = 1 << 18  # 256K

# The maximum number of bytes to buffer in a simple string.
STRBUF_LIMIT = 8192


class InbufMemoryBudget:
    """Tracks how many request-body bytes are currently held in memory.

    Instances are shared by every server (and therefore every channel)
    created by a single :func:`waitress.server.create_server` call.  At any
    point in time the sum of the bytes held in memory by request body
    buffers must not exceed ``capacity``.
    """

    def __init__(self, capacity):
        self.capacity = capacity
        self._used = 0
        self._lock = threading.Lock()

    def used(self):
        """Return the number of body bytes currently held in memory."""
        with self._lock:
            return self._used

    def try_grow(self, size):
        """Atomically reserve ``size`` bytes.

        Returns ``True`` when the reservation succeeded, ``False`` when it
        would exceed the capacity.
        """
        with self._lock:
            if self._used + size <= self.capacity:
                self._used += size
                return True
            return False

    def release(self, size):
        """Release ``size`` previously reserved bytes."""
        with self._lock:
            self._used -= size
            if self._used < 0:  # pragma: nocover - defensive
                self._used = 0


class FileBasedBuffer:
    remain = 0

    def __init__(self, file, from_buffer=None):
        self.file = file
        if from_buffer is not None:
            from_file = from_buffer.getfile()
            read_pos = from_file.tell()
            from_file.seek(0)
            while True:
                data = from_file.read(COPY_BYTES)
                if not data:
                    break
                file.write(data)
            self.remain = int(file.tell() - read_pos)
            from_file.seek(read_pos)
            file.seek(read_pos)

    def __len__(self):
        return self.remain

    def __bool__(self):
        return True

    def append(self, s):
        file = self.file
        read_pos = file.tell()
        file.seek(0, 2)
        file.write(s)
        file.seek(read_pos)
        self.remain = self.remain + len(s)

    def get(self, numbytes=-1, skip=False):
        file = self.file
        if not skip:
            read_pos = file.tell()
        if numbytes < 0:
            # Read all
            res = file.read()
        else:
            res = file.read(numbytes)
        if skip:
            self.remain -= len(res)
        else:
            file.seek(read_pos)
        return res

    def skip(self, numbytes, allow_prune=0):
        if self.remain < numbytes:
            raise ValueError(
                "Can't skip %d bytes in buffer of %d bytes" % (numbytes, self.remain)
            )
        self.file.seek(numbytes, 1)
        self.remain = self.remain - numbytes

    def newfile(self):
        raise NotImplementedError()

    def prune(self):
        file = self.file
        if self.remain == 0:
            read_pos = file.tell()
            file.seek(0, 2)
            sz = file.tell()
            file.seek(read_pos)
            if sz == 0:
                # Nothing to prune.
                return
        nf = self.newfile()
        while True:
            data = file.read(COPY_BYTES)
            if not data:
                break
            nf.write(data)
        self.file = nf

    def getfile(self):
        return self.file

    def close(self):
        if hasattr(self.file, "close"):
            self.file.close()
        self.remain = 0

    def truncate_remaining(self, keep):
        """Keep only the first ``keep`` bytes of the not-yet-consumed data.

        The file position is assumed to be at the consumption frontier (the
        number of bytes already skipped from the front).  This is used when
        a response that only ever had data queued (never sent) is revoked
        so that a replacement response can take its place.
        """
        if keep < 0 or keep > self.remain:
            raise ValueError(
                "Can't truncate %d remaining bytes to %d" % (self.remain, keep)
            )
        file = self.file
        frontier = file.tell()
        file.truncate(frontier + keep)
        file.seek(frontier)
        self.remain = keep


class TempfileBasedBuffer(FileBasedBuffer):
    def __init__(self, from_buffer=None):
        FileBasedBuffer.__init__(self, self.newfile(), from_buffer)

    def newfile(self):
        from tempfile import TemporaryFile

        return TemporaryFile("w+b")


class BytesIOBasedBuffer(FileBasedBuffer):
    def __init__(self, from_buffer=None):
        if from_buffer is not None:
            FileBasedBuffer.__init__(self, BytesIO(), from_buffer)
        else:
            # Shortcut. :-)
            self.file = BytesIO()

    def newfile(self):
        return BytesIO()


def _is_seekable(fp):
    if hasattr(fp, "seekable"):
        return fp.seekable()
    return hasattr(fp, "seek") and hasattr(fp, "tell")


class ReadOnlyFileBasedBuffer(FileBasedBuffer):
    # used as wsgi.file_wrapper

    def __init__(self, file, block_size=32768):
        self.file = file
        self.block_size = block_size  # for __iter__

        # This is for the benefit of anyone that is attempting to wrap this
        # wsgi.file_wrapper in a WSGI middleware and wants to seek, this is
        # useful for instance for support Range requests
        if _is_seekable(self.file):
            if hasattr(self.file, "seekable"):
                self.seekable = self.file.seekable

            self.seek = self.file.seek
            self.tell = self.file.tell

    def prepare(self, size=None):
        if _is_seekable(self.file):
            start_pos = self.file.tell()
            self.file.seek(0, 2)
            end_pos = self.file.tell()
            self.file.seek(start_pos)
            fsize = end_pos - start_pos
            if size is None:
                self.remain = fsize
            else:
                self.remain = min(fsize, size)
        return self.remain

    def get(self, numbytes=-1, skip=False):
        # never read more than self.remain (it can be user-specified)
        if numbytes == -1 or numbytes > self.remain:
            numbytes = self.remain
        file = self.file
        if not skip:
            read_pos = file.tell()
        res = file.read(numbytes)
        if skip:
            self.remain -= len(res)
        else:
            file.seek(read_pos)
        return res

    def __iter__(self):  # called by task if self.filelike has no seek/tell
        return self

    def next(self):
        val = self.file.read(self.block_size)
        if not val:
            raise StopIteration
        return val

    __next__ = next  # py3

    def append(self, s):
        raise NotImplementedError


class OverflowableBuffer:
    """
    This buffer implementation has four stages:
    - No data
    - Bytes-based buffer
    - BytesIO-based buffer
    - Temporary file storage
    The first two stages are fastest for simple transfers.

    When a :class:`InbufMemoryBudget` is passed as ``budget`` the buffer
    additionally cooperates with the other request body buffers created
    within the same server: the number of body bytes kept in memory by all of
    them together may never exceed the budget's capacity.  Bytes that do not
    fit in memory are kept in a temporary file instead.
    """

    overflowed = False
    buf = None
    strbuf = b""  # Bytes-based buffer.
    # Set when a temporary file could not be created or written to, so the
    # request body can not be kept completely.
    overflow_failed = False

    def __init__(self, overflow, budget=None):
        # overflow is the maximum to be stored in a StringIO buffer.
        self.overflow = overflow
        # Shared in-memory budget, or None when budgeting is disabled.
        self.budget = budget
        # Number of body bytes in this buffer charged against ``budget``.
        self._mem_bytes = 0
        # Once the underlying storage has been handed out via ``getfile``
        # the buffer may no longer be swapped out from under the application.
        self._pinned = False

    def _release_memory(self):
        if self.budget is not None and self._mem_bytes:
            self.budget.release(self._mem_bytes)
            self._mem_bytes = 0

    def __len__(self):
        buf = self.buf
        if buf is not None:
            # use buf.__len__ rather than len(buf) FBO of not getting
            # OverflowError on Python 2
            return buf.__len__()
        else:
            return self.strbuf.__len__()

    def __bool__(self):
        # use self.__len__ rather than len(self) FBO of not getting
        # OverflowError on Python 2
        return self.__len__() > 0

    def _set_small_buffer(self):
        oldbuf = self.buf
        newbuf = BytesIOBasedBuffer(oldbuf)
        self.buf = newbuf

        # Attempt to close the old buffer
        if hasattr(oldbuf, "close"):
            oldbuf.close()

        self.overflowed = False

    def _set_large_buffer(self):
        oldbuf = self.buf
        # Create the temporary file and copy the bytes already held before
        # releasing the in-memory reservation, so that a failure to create
        # the file leaves the buffer intact.
        try:
            newbuf = TempfileBasedBuffer(oldbuf)
        except Exception:
            # The body can not be stored completely; mark the buffer so the
            # request is never handed to the application and stop storing.
            self.overflow_failed = True

            return
        self._release_memory()
        self.buf = newbuf

        # Attempt to close the old buffer
        if hasattr(oldbuf, "close"):
            oldbuf.close()

        self.overflowed = True

    def _append_to_file(self, s):
        if self.overflow_failed:
            return
        try:
            self.buf.append(s)
        except Exception:
            # The body can no longer be stored completely.
            self.overflow_failed = True

    def _move_strbuf_to_buffer(self, force_large=False):
        # Materialise the bytes-based ``strbuf`` into a BytesIO or a temporary
        # file.  The bytes of the string buffer are already accounted against
        # the shared budget (each ``append`` reserved them), so no further
        # reservation is required here.  When it has to be spilled, the
        # reservation is released by ``_set_large_buffer``.
        strbuf = self.strbuf
        large = force_large or self._pinned or len(strbuf) >= self.overflow
        if large:
            self._set_large_buffer()
        else:
            self._set_small_buffer()
        buf = self.buf
        if strbuf and buf is not None:
            try:
                buf.append(strbuf)
            except Exception:
                self.overflow_failed = True
                return buf
            self.strbuf = b""
        return buf

    def _create_buffer(self):
        return self._move_strbuf_to_buffer()

    def append(self, s):
        if self.overflow_failed:
            return
        budget = self.budget
        buf = self.buf
        if buf is None:
            strbuf = self.strbuf
            if len(strbuf) + len(s) < STRBUF_LIMIT:
                if budget is None:
                    self.strbuf = strbuf + s
                    return
                if budget.try_grow(len(s)):
                    self._mem_bytes += len(s)
                    self.strbuf = strbuf + s
                    return
                # No room in the shared budget: spill the whole body to a
                # temporary file so that it stays complete.
                self._move_strbuf_to_buffer(force_large=True)
                self._append_to_file(s)
                return
            buf = self._move_strbuf_to_buffer()
            if self.overflow_failed or buf is None:
                return

        if self.overflowed or self._pinned:
            # Already in a temporary file, or the storage has been handed to
            # the application and must not be changed.
            self._append_to_file(s)
            return

        if budget is not None:
            if not budget.try_grow(len(s)):
                # The shared budget has no room left for these bytes, so move
                # the whole body to a temporary file and keep it complete.
                self._set_large_buffer()
                self._append_to_file(s)
                return
            self._mem_bytes += len(s)

        try:
            buf.append(s)
        except OSError:
            if budget is not None:
                budget.release(len(s))
                self._mem_bytes -= len(s)
            self.overflow_failed = True
            return
        # use buf.__len__ rather than len(buf) FBO of not getting
        # OverflowError on Python 2
        sz = buf.__len__()
        if sz >= self.overflow:
            self._set_large_buffer()

    def get(self, numbytes=-1, skip=False):
        buf = self.buf
        if buf is None:
            strbuf = self.strbuf
            if not skip:
                return strbuf
            buf = self._create_buffer()
        result = buf.get(numbytes, skip)
        if skip:
            self._release_read_bytes()
        return result

    def skip(self, numbytes, allow_prune=False):
        buf = self.buf
        if buf is None:
            if allow_prune and numbytes == len(self.strbuf):
                # We could slice instead of converting to
                # a buffer, but that would eat up memory in
                # large transfers.
                self.strbuf = b""
                self._release_memory()
                return
            buf = self._create_buffer()
        buf.skip(numbytes, allow_prune)
        self._release_read_bytes()

    def _release_read_bytes(self):
        # ``skip`` discards bytes from the buffer; when they lived in memory
        # their share of the budget may be handed back to other requests.
        if self.budget is None or self.overflowed:
            return
        sz = self.__len__()
        if sz < self._mem_bytes:
            self.budget.release(self._mem_bytes - sz)
            self._mem_bytes = sz

    def prune(self):
        """
        A potentially expensive operation that removes all data
        already retrieved from the buffer.
        """
        buf = self.buf
        if buf is None:
            self.strbuf = b""
            self._release_memory()
            return
        buf.prune()
        self._release_read_bytes()
        if self.overflowed and not self._pinned:
            # use buf.__len__ rather than len(buf) FBO of not getting
            # OverflowError on Python 2
            sz = buf.__len__()
            if sz < self.overflow:
                if self.budget is None:
                    # Revert to a faster buffer.
                    self._set_small_buffer()
                elif self.budget.try_grow(sz):
                    # Move back into memory, when the shared budget allows.
                    self._mem_bytes = sz
                    self._set_small_buffer()

    def getfile(self):
        buf = self.buf
        if buf is None and not self.overflow_failed:
            buf = self._create_buffer()
        # The application is about to read from the underlying storage; it
        # must no longer be swapped out from under it by another request.
        if self.budget is not None:
            self._pinned = True
        if buf is None:
            # The body could not be stored; hand out an empty stream so nothing
            # crashes, the request itself is dropped by the channel.
            return BytesIO()
        return buf.getfile()

    def close(self):
        self._release_memory()
        buf = self.buf
        if buf is not None:
            close = getattr(buf, "close", None)
            if close is not None:
                close()

    def truncate(self, keep):
        """Discard all but the first ``keep`` currently-unsent bytes.

        Unlike :meth:`skip`, this removes bytes from the tail of the queued
        data rather than consuming bytes from the front.  It is only used
        while revoking a response whose bytes have never reached the socket,
        so the caller holds the channel's outbuf lock and no flush is in
        progress.
        """
        if keep < 0 or keep > self.__len__():
            raise ValueError(
                "Can't truncate buffer of %d bytes to %d" % (self.__len__(), keep)
            )
        buf = self.buf
        if buf is None:
            self.strbuf = self.strbuf[:keep]
            return
        buf.truncate_remaining(keep)

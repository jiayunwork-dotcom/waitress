.. _waitress_api:

:mod:`waitress` API
---------------------------

.. module:: waitress

.. function:: serve(app, listen='0.0.0.0:8080', unix_socket=None, unix_socket_perms='600', threads=4, url_scheme='http', url_prefix='', ident='waitress', backlog=1024, recv_bytes=8192, send_bytes=1, outbuf_overflow=104856, outbuf_high_watermark=16777216, inbuf_overflow=52488, connection_limit=1000, cleanup_interval=30, channel_timeout=120, log_socket_errors=True, max_request_header_size=262144, max_request_body_size=1073741824, expose_tracebacks=False, inbuf_memory_budget=None)

     See :ref:`arguments` for more information.

.. function:: create_server(app, inbuf_memory_budget=None, **kw)

     Create a server for the WSGI ``app``.  All other keyword arguments are
     passed to :class:`waitress.adjustments.Adjustments`.

     ``inbuf_memory_budget`` bounds how many bytes of request bodies Waitress
     may keep in memory at once.  When it is omitted or ``None`` request
     handling is unchanged.  Otherwise it must be a non-negative integer
     (booleans and any other value raise ``ValueError``).

     Every listening address opened by a single ``create_server`` call shares
     the same budget of ``inbuf_memory_budget`` bytes; separate calls each get
     their own independent budget.

     Only the request-body bytes that are still held in Waitress' in-memory
     body buffers count against the budget.  For chunked requests the decoded
     body is counted; headers, chunk boundaries, and temporary files are not.
     The bodies that are being received, queued, and handed to the application
     are all counted, and together they never exceed the budget.  A body read
     by the application but still resident in the buffer is counted too.

     A request whose body is smaller than ``inbuf_overflow`` and no larger
     than the budget is kept in memory as long as it never overlaps another
     unfinished request body.  A body that does not fit is stored in a
     temporary file instead; which pending body is moved and when is an
     implementation detail.  The per-request ``inbuf_overflow`` and
     ``max_request_body_size`` limits still apply.

     Once a body has been handed to the application, its ``wsgi.input`` keeps
     the same underlying storage, bytes, and read position until the response
     is finished, even if another request causes the budget to be reclaimed.
     Request bodies held in memory or in a temporary file are always delivered
     in full and responses keep their original ordering.  When a temporary
     file can not be created or written to, the affected request is never
     handed to the application.

     The server returned by ``create_server`` exposes a method
     ``inbuf_memory_used()`` that returns the number of request-body bytes in
     memory at the moment it is called.  It returns ``None`` when no budget
     was configured.

"""Keep the interpreter's CA allow-list loadable inside the frozen bundle.

The CPython runtime installed on the build machine carries a local patch in
``ssl.py`` (``SSLContext.__new__``) that *always* loads a CA bundle relative to
the module file::

    _SSLContext.load_verify_locations(
        self, cafile=os.path.join(os.path.dirname(__file__), 'codex-rejected-cas.pem')
    )

In a PyInstaller one-file build ``ssl`` is imported out of ``base_library.zip``,
so ``os.path.dirname(ssl.__file__)`` points inside a zip archive and the bundle
can never exist there.  Every ``ssl.create_default_context()`` then fails with::

    FileNotFoundError: [Errno 2] No such file or directory

which killed the packaged application at startup before it bound a port.  The
build copies the exact bundle bytes to the extraction root (``--add-data``) and
this hook realigns ``ssl.__file__`` onto that root so the interpreter's own
lookup resolves.  The CA policy therefore stays byte-identical instead of being
silently dropped by catching the error.
"""

from __future__ import annotations

import os
import ssl
import sys

CA_BUNDLE_NAME = "codex-rejected-cas.pem"


def realign_ssl_module_file(meipass: str | None) -> str | None:
    """Point ``ssl.__file__`` at the bundle root when the CA file ships there."""
    if not meipass:
        return None
    bundle = os.path.join(meipass, CA_BUNDLE_NAME)
    if not os.path.isfile(bundle):
        return None
    ssl.__file__ = os.path.join(meipass, "ssl.py")
    return bundle


realign_ssl_module_file(getattr(sys, "_MEIPASS", None))

"""NAS backup service core modules.

The package is deliberately split along the boundaries requested in the
requirements document:

* :mod:`app.cloud115`  -- 115 Open API auth, upload, download, resume
* :mod:`app.hasher`    -- streaming plaintext fingerprinting (SHA1 + BLAKE3)
* :mod:`app.snapshot`  -- ZFS adapter and remote snapshot merge/GC
* :mod:`app.database`  -- SQLite schema/versioning, index and ledger stores
* :mod:`app.web`       -- single-admin FastAPI management console
"""

__version__ = "0.1.0"

APP_NAME = "nasbackup"
USER_AGENT = f"nasbackup/{__version__}"

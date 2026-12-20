"""VAZI Django database backend (Phase C).

Usage in settings.py:
    DATABASES = {"default": {
        "ENGINE": "vazi_backend",
        "NAME": "mydb",
        "HOST": "127.0.0.1",
        "PORT": "7655",          # VAZI HTTP/REST port
        "OPTIONS": {"token": "vazi_…"},   # or USER/PASSWORD
    }}
with this package's parent directory on sys.path.

Transport: REST via vazi_dbapi (DBAPI 2.0). Honest limits are in
features.py — no RETURNING, no savepoints (REST transactions are
flat), no introspection of FK/indexes yet.
"""

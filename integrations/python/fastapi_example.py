"""VAZI + FastAPI example — Phase C: TESTED with real FastAPI against
a live server (tests/test_integrations.py). The app lives in
fastapi_app.py; this module re-exports it for `uvicorn
fastapi_example:app`. Env: VAZI_HTTP_PORT (7655), VAZI_TOKEN.
"""

from fastapi_app import app, create_app  # noqa: F401

"""`python -m pme.api`: one process, JSON logs, metrics and probes on :8000.

Phase 2's "done when" needs a service that starts and logs JSON. uvicorn's own
`log_config` is disabled so its records reach the root handler that
`configure_logging` installed instead of being re-formatted by uvicorn's default.
"""



import uvicorn

from pme.platform.logging import configure_logging
from pme.platform.settings import settings

HOST = "127.0.0.1"
PORT = 8000


def main() -> None:
    configure_logging(settings.log_level)
    uvicorn.run("pme.api.app:app", host=HOST, port=PORT, log_config=None)


if __name__ == "__main__":
    main()

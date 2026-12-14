import uvicorn

from pme.platform.logging import configure_logging
from pme.platform.settings import settings

PORT = 8000


def main() -> None:
    configure_logging(settings.log_level)
    uvicorn.run("pme.api.app:app", host=settings.api_bind_host, port=PORT, log_config=None)


if __name__ == "__main__":
    main()

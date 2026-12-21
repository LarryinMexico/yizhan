from fastapi import FastAPI

from yizhan import __version__
from yizhan.api.routes import health


def create_app() -> FastAPI:
    app = FastAPI(title="Yizhan", version=__version__)
    app.include_router(health.router)
    return app

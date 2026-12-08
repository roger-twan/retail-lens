"""FastAPI 应用入口。

启动（factory 模式）：
    uvicorn retail_lens.api.main:create_app --factory --reload
"""

from fastapi import FastAPI

from retail_lens import __version__


def create_app() -> FastAPI:
    app = FastAPI(title="Retail Lens API", version=__version__)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    return app

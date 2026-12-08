"""项目配置：路径与连接信息集中在此读取，避免分散在脚本里。

所有值都可以用环境变量覆盖，方便后续 Docker Compose 部署。
"""

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _path_from_env(name: str, default: Path) -> Path:
    raw = os.getenv(name)
    return Path(raw).expanduser().resolve() if raw else default


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(
        default_factory=lambda: _path_from_env("RETAIL_LENS_DATA_DIR", PROJECT_ROOT / "data")
    )
    lakehouse_dir: Path = field(
        default_factory=lambda: _path_from_env(
            "RETAIL_LENS_LAKEHOUSE_DIR", PROJECT_ROOT / "lakehouse"
        )
    )
    postgres_dsn: str = field(
        default_factory=lambda: os.getenv(
            "RETAIL_LENS_POSTGRES_DSN",
            "postgresql://retail:retail@localhost:5432/retail_lens",
        )
    )
    redis_url: str = field(
        default_factory=lambda: os.getenv("RETAIL_LENS_REDIS_URL", "redis://localhost:6379/0")
    )

    @property
    def raw_parquet(self) -> Path:
        return self.data_dir / "FreshRetailNet-50K.parquet"


settings = Settings()

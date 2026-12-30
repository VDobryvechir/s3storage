"""Configuration: `.env` file, overridden by real environment variables."""
import os
from dataclasses import dataclass, field
from pathlib import Path


def read_env_file(path):
    values = {}
    if not Path(path).is_file():
        return values
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        name = name.strip().removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        else:
            value = value.split(" #", 1)[0].rstrip()
        values[name] = value
    return values


@dataclass
class Config:
    root: Path
    access_key: str
    secret_key: str = field(repr=False)
    host: str = "127.0.0.1"
    port: int = 9000
    route: str = ""        # URL prefix without trailing slash, e.g. "/s3"
    region: str = "us-east-1"
    domain: str = ""       # enables virtual-hosted-style: <bucket>.<domain>
    fsync: bool = True
    log_level: str = "INFO"
    exec_token: str = field(default="", repr=False)     # empty: commands cannot be executed

    @classmethod
    def load(cls, env_file):
        env = {**read_env_file(env_file), **os.environ}

        def get(name, default=""):
            return env.get(name, "").strip() or default

        missing = [n for n in ("S3_ROOT", "S3_ACCESS_KEY", "S3_SECRET_KEY") if not get(n)]
        if missing:
            raise SystemExit(f"Missing settings: {', '.join(missing)} (see .env.example)")
        # A relative root is relative to the .env file, not to the current directory.
        root = Path(env_file).resolve().parent / Path(get("S3_ROOT")).expanduser()
        route = get("S3_ROUTE").strip("/")
        return cls(
            root=root,
            access_key=get("S3_ACCESS_KEY"),
            secret_key=get("S3_SECRET_KEY"),
            host=get("S3_HOST", "127.0.0.1"),
            port=int(get("S3_PORT", "9000")),
            route=f"/{route}" if route else "",
            region=get("S3_REGION", "us-east-1"),
            domain=get("S3_DOMAIN").lower().strip("."),
            fsync=get("S3_FSYNC", "true").lower() in ("1", "true", "yes", "on"),
            log_level=get("S3_LOG_LEVEL", "INFO").upper(),
            exec_token=get("S3_EXEC_TOKEN"),
        )

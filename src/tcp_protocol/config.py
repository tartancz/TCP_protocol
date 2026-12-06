"""Zero-dependency environment variable loader for tcp_protocol."""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path


def _parse_env_file(path: Path) -> dict[str, str]:
    """Parse simple KEY=VALUE pairs from a .env file without external dependencies."""
    if not path.is_file():
        return {}
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line.removeprefix("export ").strip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key:
            result[key] = value
    return result


def load_env_connection(
    *,
    prefix: str = "TCP_PROTOCOL_",
    default_host: str,
    default_port: int = 8888,
    environ: Mapping[str, str] | None = None,
    env_file: str | Path | None = None,
    host: str | None = None,
    port: int | None = None,
    auth_token: str | None = None,
) -> tuple[str, int, str | None]:
    """Resolve (host, port, auth_token) from env vars, optional env_file, and overrides."""
    merged: dict[str, str] = {}
    if env_file is not None:
        merged.update(_parse_env_file(Path(env_file).expanduser()))
    merged.update(os.environ if environ is None else environ)

    def _get(suffix: str) -> str | None:
        raw = merged.get(f"{prefix}{suffix}")
        if raw is None:
            return None
        stripped = raw.strip()
        return stripped if stripped else None

    resolved_host = host if host is not None else (_get("HOST") or default_host)

    if port is not None:
        resolved_port = port
    else:
        raw_port = _get("PORT")
        if raw_port is None:
            resolved_port = default_port
        else:
            try:
                resolved_port = int(raw_port)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid integer value for {prefix}PORT: {raw_port!r}"
                ) from exc

    if not 0 <= resolved_port <= 65535:
        raise ValueError(f"Port must be between 0 and 65535, got {resolved_port}.")

    resolved_token = auth_token if auth_token is not None else _get("AUTH_TOKEN")
    return resolved_host, resolved_port, resolved_token

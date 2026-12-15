"""Generate private Compose credentials once. Existing .env files are preserved."""

import os
import secrets
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    env = root / ".env"
    os.umask(0o077)
    names = ("RS_TOKEN", "RS_ADMIN_TOKEN", "RS_NODE_TOKEN", "RS_POSTGRES_PASSWORD", "RS_GRAFANA_PASSWORD")
    if not env.exists():
        with env.open("x") as stream:
            stream.write("RS_URL=http://127.0.0.1:8800\n")
            for name in names:
                stream.write(f"{name}={secrets.token_hex(32)}\n")
    values = dict(line.split("=", 1) for line in env.read_text().splitlines() if "=" in line)
    if any(len(values.get(k, "")) < 24 or not values[k].isascii() or not values[k].isalnum()
           for k in names):
        raise SystemExit("Existing .env does not contain all required alphanumeric credentials.")
    runtime = root / "deploy" / ".runtime"
    runtime.mkdir(exist_ok=True, mode=0o700)
    runtime.chmod(0o700)
    key = runtime / "metrics-token"
    key.write_text(values["RS_ADMIN_TOKEN"])
    # The parent directory is owner-only. Bind just the file into Prometheus,
    # whose unprivileged user has a different UID inside the container.
    key.chmod(0o644)
    print("Compose credentials ready. Keep .env and deploy/.runtime private.")


if __name__ == "__main__":
    main()

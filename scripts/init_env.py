"""Crée .env à partir de .env.example en générant chaque secret. Ne remplace jamais un .env existant."""
import base64
import pathlib
import secrets

root = pathlib.Path(__file__).resolve().parents[1]
target = root / ".env"
if target.exists():
    raise SystemExit(".env existe déjà : rien n'a été modifié.")
lines = []
for line in (root / ".env.example").read_text(encoding="utf-8").splitlines():
    if line.endswith("=__GENERE__"):
        key = line.split("=")[0]
        value = (base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
                 if key == "AIRFLOW_FERNET_KEY" else secrets.token_hex(16))
        line = f"{key}={value}"
    lines.append(line)
target.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
print(".env créé avec des secrets aléatoires.")

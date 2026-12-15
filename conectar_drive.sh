#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
mkdir -p data/rclone
CONF_FILE="$(pwd)/data/rclone/rclone.conf"

python3 - "$CONF_FILE" << 'PYEOF'
import json, re, shutil, subprocess, sys
from pathlib import Path

conf_file = Path(sys.argv[1])

print("=" * 66)
print("☁️  Conectar Google Drive ao DVR Virtual (via rclone)")
print("=" * 66)
print("Aguardando geração do link de login do Google...\n")

cmd = [
    "docker", "run", "--rm", "--network", "host",
    "rclone/rclone:latest", "authorize", "drive", "--auth-no-open-browser",
]
if shutil.which("rclone"):
    cmd = ["rclone", "authorize", "drive", "--auth-no-open-browser"]

proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
all_lines = []
opened = False
for line in proc.stdout:
    all_lines.append(line)
    m = re.search(r"(http://127\.0\.0\.1:53682/auth\S+)", line)
    if m:
        url = m.group(1)
        print("👉 ABRA ESTE LINK NO NAVEGADOR PARA AUTORIZAR O GOOGLE DRIVE:")
        print(f"\n   {url}\n")
        print("⏳ Aguardando você clicar em 'Permitir' no navegador...")
        if not opened and shutil.which("xdg-open"):
            opened = True
            subprocess.Popen(["xdg-open", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

proc.wait()
full_out = "".join(all_lines)
m_tok = re.search(r"(\{.*\"access_token\".*\})", full_out, re.S)
if not m_tok:
    print("\n❌ Não foi possível capturar o token OAuth. Saída do rclone:")
    print(full_out[-600:])
    sys.exit(1)

# Extrai o JSON válido do token
tok_raw = m_tok.group(1).strip()
end_idx = tok_raw.find("}") + 1
tok_json = json.dumps(json.loads(tok_raw[:end_idx]), separators=(",", ":"))

conf_file.write_text(
    f"[gdrive]\ntype = drive\nscope = drive\ntoken = {tok_json}\n",
    encoding="utf-8",
)
print(f"\n✅ Token salvo em: {conf_file}")
print("🔎 Testando conexão com seu Google Drive dentro do container...")
r = subprocess.run(
    ["docker", "exec", "dvr-virtual", "rclone", "--config", "/root/.config/rclone/rclone.conf", "about", "gdrive:"],
    text=True,
)
if r.returncode == 0:
    print("\n🚀 Google Drive 100% conectado! As gravações já vão começar a subir para 'DVR-YooSee' no seu Drive.")
else:
    print("\n⚠️ Token salvo, mas o teste 'about' retornou erro acima.")
PYEOF

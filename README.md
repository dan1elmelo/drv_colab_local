# DVR Virtual — Google Colab & Máquina Local (Docker)

DVR / NVR virtual *source-available* para **câmeras IP chinesas (YooSee e ICSee / DVRIP)** com visualização ao vivo no navegador, **áudio AAC**, **controle PTZ 360°**, **gravação em HD no Google Drive** e **acesso remoto via QR Code no celular**.

> **Flexível para dois cenários:** este projeto é **adaptável tanto para rodar na nuvem pelo Google Colab** (zero hardware ligado além das câmeras e roteador) **quanto em uma máquina local via Docker** (ideal para operação contínua 24h, detecção de movimento e links QR persistentes).

---

## Comparativo: Máquina Local (Docker) vs. Google Colab

| Recurso | Máquina Local (Docker) | Google Colab (`DVR_Virtual_Colab.ipynb`) |
| :--- | :--- | :--- |
| **Hardware necessário** | PC, notebook, mini-PC ou Raspberry Pi | **Zero** (roda nos servidores do Google) |
| **Tempo de execução** | Contínuo 24h (`restart: unless-stopped`) | Sessão temporária (limite do Colab gratuito) |
| **Câmeras suportadas** | YooSee (RTSP + ONVIF PTZ) e ICSee (DVRIP + PTZ via `go2rtc`) | YooSee (RTSP + ONVIF PTZ) e ICSee (DVRIP + PTZ via `go2rtc`) |
| **Gravação no Google Drive** | Automática via `rclone` (modo **Enviar e Apagar** para poupar SSD) + limpeza cíclica | Direto no Drive montado (`/content/drive/MyDrive`) + limpeza cíclica |
| **Modos de gravação** | Individual por câmera: `Off`, `Movimento` (pré/pós-buffer HD) ou `24h` | Contínuo em blocos `.mp4` |
| **Áudio** | Sim (AAC 16 kHz ao vivo e nas gravações) | Opcional (`INCLUIR_AUDIO`) |
| **Acesso no celular (4G/5G)** | **Cloudflare Tunnel + QR Code** (geral ou por câmera) com tokens revogáveis | Link público temporário via `trycloudflare.com` |
| **Contorno de Hairpin NAT** | Sidecar opcional `Cloudflare WARP` (`SOCKS5_PROXY`) | Não precisa (o Colab já acessa de fora da rede) |

---

## Principais Recursos

- **Compatibilidade real com câmeras chinesas:**
  - **YooSee (RTSP/TCP):** inclui proxy corretor transparente para o bug de cabeçalho `Transport: RTP/AVP` (sem `/TCP`) do firmware YooSee + controle **PTZ 360° via ONVIF** (porta `5000`).
  - **ICSee / XMeye (DVRIP):** tradução nativa da porta `34567` para RTSP via **`go2rtc`** + controle **PTZ 360° via DVRIP (`OPPTZControl`)** com suporte a inversão de eixos (`invert_x` / `invert_y`).
- **Controles individuais por câmera (modo Docker, salvos em `data/state/camera_settings.json`):**
  - **Gravação individual:** `⏹ Off` (só ao vivo), `🏃 Movimento` (detector leve em NumPy com ~8s de pré-movimento, ~20s de pós-movimento e sensibilidade Baixa/Média/Alta) ou `⏺ 24h` (blocos contínuos em HD original `-c:v copy`).
  - **Pausar/Conectar individual (`⏸ Pausar` / `▶ Conectar`):** interrompe completamente o FFmpeg e as reconexões quando uma câmera estiver desligada.
- **Google Drive inteligente (modo Docker):**
  - Modo **Enviar e Apagar (`DELETE_AFTER_UPLOAD=true`)**: remove o `.mp4` do disco local assim que o `rclone` confirma o envio ao Drive, mantendo apenas um buffer de emergência (`LOCAL_MAX_GB=0.5`).
  - **Player embutido + Download HD direto do Drive:** lista vídeos do Drive com `--fast-list`, baixa sob demanda para cache temporário (`PLAY_CACHE_MAX_MB=150`) e converte H.265 → H.264 automaticamente para reproduzir no navegador.
  - **Monitor de conexão + Login OAuth no painel:** indicador em tempo real do status do Google Drive e botão para autenticar/reconectar sem precisar abrir o terminal.
- **Acesso remoto por QR Code (4G/5G / outra rede):**
  - Túnel HTTPS gratuito integrado via `cloudflared` (com suporte opcional a domínio fixo via `CLOUDFLARE_TUNNEL_TOKEN`).
  - Botão **📱 QR / Celular** (todas as câmeras) e **📱 QR** em cada câmera específica: gera QR Code SVG offline (`segno`) com **token aleatório**, validade configurável (`1h`, `24h`, `7d` ou permanente), opção de permitir ou bloquear PTZ e botão **🗑 Revogar**.
  - **Segurança:** o painel administrativo completo fica acessível na rede local e é bloqueado (`403`) pela internet externa (a menos que você defina `WEB_PASSWORD`).

---

## Modo 1 — Rodando em Máquina Local (Docker)

### 1. Pré-requisitos
- Docker + Docker Compose instalados.
- Câmeras acessíveis pela rede local (LAN) **ou** pela internet (redirecionamento de portas no roteador / CGNAT fixo).

### 2. Configurar ambiente e câmeras
Copie os arquivos de exemplo e preencha com os dados das suas câmeras:
```bash
cp .env.example .env
cp config.example.json config.json
```
Edite `.env` (informe `CAMERA_PASSWORD` e ajuste `DRIVE_MAX_GB`, `LOCAL_MAX_GB`, `SOCKS5_PROXY`, etc.) e edite `config.json` com os IPs, portas e usuários das suas câmeras.

> **Dica de rede (`SOCKS5_PROXY`):** se você acessa suas câmeras por IP público estando na mesma operadora (sem *Hairpin NAT*), mantenha `SOCKS5_PROXY=warp:1080`. Se suas câmeras estiverem na mesma rede local (`192.168.x.x`) ou seu provedor tiver *Hairpin NAT*, deixe `SOCKS5_PROXY=` vazio para economizar RAM.

### 3. Subir o DVR
```bash
docker compose up -d --build
```
Acesse o painel no navegador: **http://localhost:8090**

### 4. Conectar o Google Drive (1 única vez)
Você pode conectar direto clicando em **☁️ Drive → Conectar / Reconectar Conta Google** dentro do painel web, ou pelo terminal:
```bash
./conectar_drive.sh
```
O token é salvo em `data/rclone/rclone.conf` (ignorado pelo Git) e o DVR inicia o envio automático para a pasta configurada em `RCLONE_REMOTE`.

### 5. Comandos úteis
```bash
docker compose logs -f dvr      # Ver logs em tempo real
docker compose restart dvr      # Reiniciar após editar config.json ou .env
docker compose down             # Parar os containers
```

---

## Modo 2 — Rodando no Google Colab (Zero Hardware Local)

Se você não quiser deixar nenhum computador ligado em casa, pode adaptar e rodar o DVR diretamente no **Google Colab**:

1. Abra o arquivo [DVR_Virtual_Colab.ipynb](DVR_Virtual_Colab.ipynb) no [Google Colab](https://colab.research.google.com/).
2. Na célula de configuração (`CAMERAS_CONFIG`), preencha o IP público (ou DDNS), as portas redirecionadas no seu roteador e os usuários de cada câmera.
3. Execute as células em ordem:
   - Monta seu **Google Drive** diretamente no Colab (`/content/drive/MyDrive/DVR-YooSee`);
   - Instala `ffmpeg`, `go2rtc` e `cloudflared`;
   - Solicita a senha das câmeras de forma segura (`getpass`, sem salvar no notebook);
   - Sobe o servidor web e gera um link público `https://...trycloudflare.com` para visualizar no navegador ou celular.

> **Limitação do Colab:** o Google Colab gratuito encerra a máquina virtual após algumas horas de uso/inatividade. Para gravação contínua 24h, recomenda-se o **Modo 1 (Docker local)** em um computador, mini-PC ou servidor doméstico.

---

## Exemplo de Redirecionamento de Portas (para acesso externo / Colab)

Caso suas câmeras fiquem em outra residência ou você rode o DVR no Google Colab, configure **Port Forwarding** no roteador do local das câmeras:

| Tipo de Câmera | Porta Interna (LAN) | Protocolo | Exemplo de Porta Externa (WAN) | Função |
| :--- | :---: | :---: | :---: | :--- |
| **YooSee** | `554` | TCP | `38321`, `38322`, ... | Vídeo + Áudio RTSP |
| **YooSee** | `5000` | TCP | `38331`, `38332`, ... | Controle PTZ 360° (ONVIF) |
| **ICSee / XMeye** | `34567` | TCP | `35821`, `35822`, ... | Vídeo + Áudio + PTZ (DVRIP) |

> **Dica:** reserve o IP local de cada câmera no DHCP do roteador (por endereço MAC) para evitar que os IPs mudem após queda de energia.

---

## Estrutura do Projeto

- `dvr_server.py` — Servidor principal (Flask + FFmpeg + proxy YooSee + `go2rtc` + detector de movimento + `rclone` + `cloudflared` + QR Code)
- `DVR_Virtual_Colab.ipynb` — Versão adaptada em notebook para execução no Google Colab
- `Dockerfile` e `docker-compose.yml` — Stack Docker local (`dvr` + sidecar `warp`)
- `config.example.json` e `.env.example` — Modelos de configuração (seus arquivos reais `config.json`, `.env` e `data/` ficam protegidos no `.gitignore`)
- `conectar_drive.sh` — Assistente de linha de comando para autenticar o `rclone` com o Google Drive
- `LICENSE` — Licença de Uso Pessoal e Não-Comercial (*Source-Available*)
- `.github/FUNDING.yml` e `assets/pix-qrcode.svg` — Apoio ao projeto via Pix

---

## Aviso Legal e Atribuição de Marcas

- **Uso Próprio e Educacional (*Bring Your Own Data / Storage*):** este projeto consiste exclusivamente em software de automação e visualização destinado ao **uso pessoal, doméstico ou educacional** sobre câmeras, redes e contas de armazenamento de propriedade do próprio usuário. O projeto **não hospeda, não distribui nem fornece** streams, servidores ou conteúdo de terceiros.
- **Independência de Marcas e APIs:** este é um projeto independente, sem qualquer vínculo, afiliação ou endosso oficial da **Google** (Google Colab / Google Drive), **Cloudflare** (WARP / Cloudflare Tunnel), **YooSee**, **ICSee / XMeye**, **FFmpeg**, **go2rtc** ou **rclone**. Cada usuário deve autenticar suas próprias contas e credenciais localmente.

---

## Licença

Este projeto é distribuído sob a **[Licença de Uso Pessoal e Não-Comercial (Source-Available)](./LICENSE)**.
Uso pessoal e educacional gratuito; revenda, SaaS pago ou uso comercial/corporativo requerem autorização prévia do autor.

---

## Implantação, Consultoria & Licença Comercial

Precisa deste projeto **instalado, adaptado ou integrado** na sua infraestrutura/ambiente, ou deseja adquirir uma licença para uso comercial/corporativo?

- Entre em contato pelo perfil do GitHub: **[@dan1elmelo](https://github.com/dan1elmelo)** (LinkedIn e redes na bio).

---

## Apoie o Projeto (Pix)

Se este projeto foi útil ou economizou tempo para você, considere apoiar o desenvolvimento contínuo com qualquer valor via **Pix**:

<p align="center">
  <img src="./assets/pix-qrcode.svg" alt="QR Code Pix — Apoie o projeto" width="200">
</p>

- **Chave Pix (Aleatória):** `32c0e07e-81f5-4f19-add2-93bea70a4f15`
- **Pix Copia e Cola** *(clique no botão de copiar no canto do bloco abaixo)*:

```text
00020126580014BR.GOV.BCB.PIX013632c0e07e-81f5-4f19-add2-93bea70a4f155204000053039865802BR5920Daniel Pinto de Melo6009SAO PAULO62140510LBLcJYVXrq63046C01
```

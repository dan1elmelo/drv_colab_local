#!/usr/bin/env python3
"""
DVR Virtual Local (Docker) — 3 YooSee (RTSP + ONVIF PTZ) + 2 ICSee (go2rtc DVRIP + DVRIP PTZ)
Com proxy SOCKS5 (Cloudflare WARP), gravação local em HD original (-c:v copy)
e upload + limpeza cíclica automática no Google Drive via rclone.
"""
import base64
import functools
import glob
import hashlib
import io
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import re
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import numpy as np
import requests
import segno
import socks
from flask import Flask, Response, abort, jsonify, request, send_file, send_from_directory

LOGS_DIR = os.environ.get("LOGS_DIR", "/data/logs")
os.makedirs(LOGS_DIR, exist_ok=True)
DVR_LOG_FILE = os.path.join(LOGS_DIR, "dvr.log")
GO2RTC_LOG_FILE = os.path.join(LOGS_DIR, "go2rtc.log")

_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
_root_log = logging.getLogger()
_root_log.setLevel(logging.INFO)
_fh = RotatingFileHandler(DVR_LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler()
_sh.setFormatter(_fmt)
_root_log.handlers = [_sh, _fh]
logging.getLogger("werkzeug").setLevel(logging.ERROR)
log = logging.getLogger("dvr")

# ==============================================================================
# Configurações via ambiente (.env) e config.json
# ==============================================================================
CONFIG_PATH = os.environ.get("CONFIG_PATH", "/app/config.json")
RECORDINGS_DIR = os.environ.get("RECORDINGS_DIR", "/data/recordings")
STATE_DIR = os.environ.get("STATE_DIR", "/data/state")
SETTINGS_FILE = os.path.join(STATE_DIR, "camera_settings.json")
SHARES_FILE = os.path.join(STATE_DIR, "shares.json")
BUFFER_DIR = "/tmp/dvr_buffer"
HLS_DIR = "/tmp/dvr_hls"
RING_DIR = "/tmp/dvr_ring"
MOTION_DIR = "/tmp/dvr_motion"
MOTION_EVENTS_DIR = "/tmp/dvr_motion_events"
PLAY_CACHE_DIR = "/tmp/dvr_play_cache"
RCLONE_CONF = "/root/.config/rclone/rclone.conf"

CAMERA_PASSWORD = os.environ.get("CAMERA_PASSWORD", "")
WEB_PASSWORD = os.environ.get("WEB_PASSWORD", "")
SOCKS5_PROXY = os.environ.get("SOCKS5_PROXY", "").strip()
RCLONE_REMOTE = os.environ.get("RCLONE_REMOTE", "gdrive:DVR-YooSee").strip()
DRIVE_MAX_GB = float(os.environ.get("DRIVE_MAX_GB", "10.0"))
LOCAL_MAX_GB = float(os.environ.get("LOCAL_MAX_GB", "0.5"))
DELETE_AFTER_UPLOAD = os.environ.get("DELETE_AFTER_UPLOAD", "true").strip().lower() in ("1", "true", "yes", "on")
PLAY_CACHE_MAX_MB = float(os.environ.get("PLAY_CACHE_MAX_MB", "150"))
PORT = int(os.environ.get("PORT", "8090"))
TUNNEL_ENABLED = os.environ.get("TUNNEL_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
CLOUDFLARE_TUNNEL_TOKEN = os.environ.get("CLOUDFLARE_TUNNEL_TOKEN", "").strip()
CLOUDFLARE_PUBLIC_URL = os.environ.get("CLOUDFLARE_PUBLIC_URL", "").strip().rstrip("/")

with open(CONFIG_PATH, "r", encoding="utf-8") as _f:
    CFG = json.load(_f)

QUALIDADE_STREAM = CFG.get("stream_quality", "onvif1")
DURACAO_BLOCO_SEGUNDOS = int(CFG.get("segment_seconds", 300))
INCLUIR_AUDIO = bool(CFG.get("include_audio", False))
MODO_AO_VIVO = CFG.get("live_mode", "leve_h264")

for _d in (RECORDINGS_DIR, STATE_DIR, BUFFER_DIR, HLS_DIR, RING_DIR, MOTION_DIR, MOTION_EVENTS_DIR, PLAY_CACHE_DIR):
    os.makedirs(_d, exist_ok=True)


# ==============================================================================
# Rede: helper SOCKS5 (Cloudflare WARP sidecar ou conexão direta)
# ==============================================================================
def _parse_socks5():
    if not SOCKS5_PROXY:
        return None
    raw = SOCKS5_PROXY.replace("socks5h://", "").replace("socks5://", "")
    host, _, port_s = raw.partition(":")
    return host, int(port_s or 1080)


def connect_target(host: str, port: int, timeout: float = 10.0) -> socket.socket:
    proxy = _parse_socks5()
    if proxy:
        s = socks.socksocket(socket.AF_INET, socket.SOCK_STREAM)
        s.set_proxy(socks.SOCKS5, proxy[0], proxy[1], rdns=True)
        s.settimeout(timeout)
        s.connect((host, int(port)))
        return s
    return socket.create_connection((host, int(port)), timeout=timeout)


def requests_proxies():
    if not SOCKS5_PROXY:
        return None
    url = SOCKS5_PROXY if "://" in SOCKS5_PROXY else f"socks5h://{SOCKS5_PROXY}"
    return {"http": url, "https": url}


def wait_for_warp():
    proxy = _parse_socks5()
    if not proxy:
        log.info("Modo de rede: conexão DIRETA (sem SOCKS5_PROXY)")
        return
    log.info("Aguardando proxy Cloudflare WARP em %s:%s...", proxy[0], proxy[1])
    for attempt in range(1, 25):
        try:
            r = requests.get("https://api.ipify.org", proxies=requests_proxies(), timeout=4)
            if r.status_code == 200 and r.text.strip():
                log.info("Cloudflare WARP pronto! IP externo do DVR: %s", r.text.strip())
                return
        except Exception:
            pass
        time.sleep(2)
    log.warning("WARP demorou para responder api.ipify.org; continuando inicialização assim mesmo...")


# ==============================================================================
# Proxies TCP Locais (YooSee RTSP/TCP Fix + Túnel TCP transparente p/ go2rtc)
# ==============================================================================
def _pipe_raw(src: socket.socket, dst: socket.socket):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except Exception:
            pass


def _pipe_yoosee_cam_to_cli(cam: socket.socket, cli: socket.socket):
    binary_mode = False
    try:
        while True:
            data = cam.recv(65536)
            if not data:
                break
            if not binary_mode:
                if data.startswith(b"$"):
                    binary_mode = True
                elif b"Transport: RTP/AVP;" in data and b"interleaved=" in data:
                    data = data.replace(b"Transport: RTP/AVP;", b"Transport: RTP/AVP/TCP;")
            cli.sendall(data)
    except Exception:
        pass
    finally:
        try:
            cli.shutdown(socket.SHUT_WR)
        except Exception:
            pass


def start_local_tunnel(target_host: str, target_port: int, yoosee_rtsp_fix: bool = False) -> int:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(32)
    local_port = srv.getsockname()[1]

    def accept_loop():
        while True:
            try:
                cli, _ = srv.accept()
            except OSError:
                break

            def handle(c=cli):
                cam = None
                try:
                    cam = connect_target(target_host, target_port, timeout=10)
                    cam.settimeout(None)
                    c.settimeout(None)
                    cam_fn = _pipe_yoosee_cam_to_cli if yoosee_rtsp_fix else _pipe_raw
                    t1 = threading.Thread(target=_pipe_raw, args=(c, cam), daemon=True)
                    t2 = threading.Thread(target=cam_fn, args=(cam, c), daemon=True)
                    t1.start()
                    t2.start()
                    t1.join()
                    t2.join()
                except Exception:
                    pass
                finally:
                    for sock_obj in (cam, c):
                        if sock_obj:
                            try:
                                sock_obj.close()
                            except Exception:
                                pass

            threading.Thread(target=handle, daemon=True).start()

    threading.Thread(target=accept_loop, daemon=True).start()
    return local_port


# ==============================================================================
# Controlador PTZ 360° ONVIF (YooSee porta 5000)
# ==============================================================================
class YooseePTZ:
    def __init__(self, host, onvif_port, user, password):
        self.host = host
        self.port = onvif_port
        self.user = user
        self.password = password
        self.ptz_path = "/onvif/ptz_service"
        self.media_path = "/onvif/media_service"
        self.profile_token = "IPCProfilesToken0"
        self._discovered = False

    def _wsse(self):
        nonce_raw = os.urandom(16)
        created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        digest = hashlib.sha1(nonce_raw + created.encode("utf-8") + self.password.encode("utf-8")).digest()
        return (
            '<Security s:mustUnderstand="1" xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd">'
            "<UsernameToken>"
            f"<Username>{self.user}</Username>"
            f'<Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">{base64.b64encode(digest).decode()}</Password>'
            f'<Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary">{base64.b64encode(nonce_raw).decode()}</Nonce>'
            f'<Created xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">{created}</Created>'
            "</UsernameToken></Security>"
        )

    def _soap_post(self, path, body, action="", timeout=4.0):
        url = f"http://{self.host}:{self.port}{path}"
        xml = (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope">'
            f"<s:Header>{self._wsse()}</s:Header>"
            f'<s:Body xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">{body}</s:Body>'
            "</s:Envelope>"
        )
        ctype = "application/soap+xml; charset=utf-8" + (f'; action="{action}"' if action else "")
        try:
            r = requests.post(
                url,
                data=xml.encode("utf-8"),
                headers={"Content-Type": ctype, "Connection": "close"},
                proxies=requests_proxies(),
                timeout=timeout,
            )
            return r.status_code, r.text
        except requests.exceptions.ConnectionError as e:
            if "RemoteDisconnected" in str(e) or "Connection aborted" in str(e):
                return 200, ""
            return 0, str(e)
        except requests.exceptions.Timeout:
            return 0, "timeout"
        except Exception as e:
            return 0, str(e)

    def discover(self):
        if self._discovered or not self.port:
            return self._discovered
        code, txt = self._soap_post(
            "/onvif/device_service",
            '<GetCapabilities xmlns="http://www.onvif.org/ver10/device/wsdl"><Category>All</Category></GetCapabilities>',
            "http://www.onvif.org/ver10/device/wsdl/GetCapabilities",
            timeout=5.0,
        )
        if code == 200 and txt:
            m_ptz = re.search(r"<[^:>]*PTZ[^>]*>.*?<[^:>]*XAddr[^>]*>([^<]+)</", txt, re.S | re.I)
            if m_ptz:
                p = urlparse(m_ptz.group(1).strip()).path
                if p:
                    self.ptz_path = p
            m_med = re.search(r"<[^:>]*Media[^>]*>.*?<[^:>]*XAddr[^>]*>([^<]+)</", txt, re.S | re.I)
            if m_med:
                p = urlparse(m_med.group(1).strip()).path
                if p:
                    self.media_path = p
            code2, txt2 = self._soap_post(
                self.media_path,
                '<GetProfiles xmlns="http://www.onvif.org/ver10/media/wsdl"/>',
                "http://www.onvif.org/ver10/media/wsdl/GetProfiles",
                timeout=5.0,
            )
            if code2 == 200 and txt2:
                m_tok = re.search(r'<[^:>]*Profiles[^>]*token="([^"]+)"', txt2)
                if m_tok:
                    self.profile_token = m_tok.group(1)
            self._discovered = True
        return self._discovered

    def move(self, x, y, duration=0.45):
        if not self.port:
            return False, "Porta ONVIF não configurada"
        if not self._discovered:
            self.discover()
        body = (
            '<ContinuousMove xmlns="http://www.onvif.org/ver20/ptz/wsdl">'
            f"<ProfileToken>{self.profile_token}</ProfileToken>"
            f'<Velocity><PanTilt x="{x:.2f}" y="{y:.2f}" xmlns="http://www.onvif.org/ver10/schema"/></Velocity>'
            "</ContinuousMove>"
        )
        code, txt = self._soap_post(self.ptz_path, body, "http://www.onvif.org/ver20/ptz/wsdl/ContinuousMove", timeout=3.0)
        if code != 200 and self.ptz_path != "/onvif/device_service":
            code, txt = self._soap_post("/onvif/device_service", body, "http://www.onvif.org/ver20/ptz/wsdl/ContinuousMove", timeout=3.0)
            if code == 200:
                self.ptz_path = "/onvif/device_service"
        if code == 200 and duration and duration > 0:
            time.sleep(duration)
            self.stop()
        return (code == 200), (f"OK ({self.profile_token})" if code == 200 else f"HTTP {code}: {txt[:120]}")

    def stop(self):
        if not self.port:
            return False, "Porta ONVIF não configurada"
        body = (
            '<Stop xmlns="http://www.onvif.org/ver20/ptz/wsdl">'
            f"<ProfileToken>{self.profile_token}</ProfileToken>"
            "<PanTilt>true</PanTilt><Zoom>true</Zoom>"
            "</Stop>"
        )
        code, txt = self._soap_post(self.ptz_path, body, "http://www.onvif.org/ver20/ptz/wsdl/Stop", timeout=2.5)
        return (code == 200), ("Parado" if code == 200 else f"HTTP {code}: {txt[:120]}")


# ==============================================================================
# Controlador PTZ 360° & Credenciais DVRIP / Sofia (ICSee porta 34567)
# ==============================================================================
def sofia_hash(password: str) -> str:
    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    digest = hashlib.md5(password.encode("utf-8")).digest()
    return "".join(chars[(digest[i] + digest[i + 1]) % 62] for i in range(0, 16, 2))


def _dvrip_recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("EOF")
        buf.extend(chunk)
    return bytes(buf)


def _dvrip_cmd(sock, session, seq, cmd_id, payload_dict):
    raw = (json.dumps(payload_dict, separators=(",", ":")) + "\n\x00").encode("utf-8")
    hdr = struct.pack("<BBHIIBBHI", 255, 0, 0, session, seq, 0, 0, cmd_id, len(raw))
    sock.sendall(hdr + raw)
    rhdr = _dvrip_recv_exact(sock, 20)
    if rhdr[0] != 255:
        raise ValueError("Cabeçalho DVRIP inválido")
    new_session = struct.unpack("<I", rhdr[4:8])[0]
    size = struct.unpack("<I", rhdr[16:20])[0]
    body = _dvrip_recv_exact(sock, size) if size > 0 else b"{}"
    return new_session, json.loads(body.rstrip(b"\x00\n").decode("utf-8", errors="ignore") or "{}")


def dvrip_probe_credentials(host, port, preferred_user, preferred_pass):
    users = list(dict.fromkeys([u for u in (preferred_user, "admin") if u]))
    candidates = [(u, preferred_pass) for u in users] + [(u, "") for u in users]
    seen = set()
    for u, p in candidates:
        if (u, p) in seen:
            continue
        seen.add((u, p))
        try:
            s = connect_target(host, port, timeout=5)
            s.settimeout(5)
            _, res = _dvrip_cmd(s, 0, 0, 1000, {
                "EncryptType": "MD5",
                "LoginType": "DVRIP-Web",
                "PassWord": sofia_hash(p),
                "UserName": u,
            })
            s.close()
            if res.get("Ret") in (100, 515):
                return u, p, "ok"
            if res.get("Ret") == 206:
                log.warning("⚠️ Usuário '%s' bloqueado temporariamente (Ret=206) em %s:%s — reinicie a câmera pelo app ICSee para desbloquear.", u, host, port)
                return u, p, "locked"
        except Exception:
            pass
    return preferred_user, preferred_pass, "failed"


class DvripPTZ:
    def __init__(self, host, port, user, password):
        self.host = host
        self.port = port
        self.user = user
        self.password = password

    def _send_ptz(self, command, preset=65535, duration=0.45):
        s = connect_target(self.host, self.port, timeout=5)
        s.settimeout(5)
        try:
            session, res = _dvrip_cmd(s, 0, 0, 1000, {
                "EncryptType": "MD5",
                "LoginType": "DVRIP-Web",
                "PassWord": sofia_hash(self.password),
                "UserName": self.user,
            })
            if res.get("Ret") not in (100, 515):
                return False, f"Login DVRIP recusado (Ret={res.get('Ret')})"
            sid_hex = f"0x{session:08X}"
            payload = {
                "Name": "OPPTZControl",
                "SessionID": sid_hex,
                "OPPTZControl": {
                    "Command": command,
                    "Parameter": {
                        "AUX": {"Number": 0, "Status": "Off"},
                        "Channel": 0,
                        "MenuOpts": "Enter",
                        "POINT": {"bottom": 0, "left": 0, "right": 0, "top": 0},
                        "Pattern": "SetBegin",
                        "Preset": preset,
                        "Step": 5,
                    },
                },
            }
            _dvrip_cmd(s, session, 1, 1400, payload)
            if duration and duration > 0 and preset != -1:
                time.sleep(duration)
                payload["OPPTZControl"]["Parameter"]["Preset"] = -1
                _dvrip_cmd(s, session, 2, 1400, payload)
            return True, f"DVRIP OK ({command})"
        finally:
            s.close()

    def move(self, x, y, duration=0.45):
        if x < 0:
            cmd = "DirectionLeft"
        elif x > 0:
            cmd = "DirectionRight"
        elif y > 0:
            cmd = "DirectionUp"
        else:
            cmd = "DirectionDown"
        try:
            return self._send_ptz(cmd, preset=65535, duration=duration)
        except Exception as e:
            return False, f"DVRIP erro: {str(e)[:100]}"

    def stop(self):
        try:
            return self._send_ptz("DirectionRight", preset=-1, duration=0)
        except Exception as e:
            return False, f"DVRIP erro: {str(e)[:100]}"


# ==============================================================================
# Estado Global do DVR + Uploader Google Drive (rclone)
# ==============================================================================
STOP_EVENT = threading.Event()
CAMERAS = []
PTZ_CONTROLLERS = {}
DVR_PROCS = {}
DVR_STATUS = {}
CAMERA_SETTINGS = {}
_SETTINGS_LOCK = threading.Lock()
MOTION_RECORDERS = {}
GO2RTC_PROC = None
_CONVERT_LOCK = threading.Lock()
_UPLOAD_QUEUE = []
_UPLOAD_LOCK = threading.Lock()
_DRIVE_LIST_CACHE = {"ts": 0.0, "items": []}
_DRIVE_LIST_LOCK = threading.Lock()

VALID_RECORD_MODES = ("off", "motion", "continuous")
VALID_SENSITIVITIES = ("low", "medium", "high")
SENSITIVITY_PARAMS = {
    "low": (34.0, 3.0),     # (limiar diferença pixel, % mínimo de área)
    "medium": (25.0, 1.4),
    "high": (18.0, 0.6),
}
POST_MOTION_SECONDS = 20.0
MAX_MOTION_EVENT_SECONDS = 300.0


def _default_cam_setting():
    return {
        "paused": False,
        "record_mode": "continuous" if CFG.get("record_enabled", True) else "off",
        "motion_sensitivity": "medium",
    }


def load_camera_settings():
    saved = {}
    if os.path.isfile(SETTINGS_FILE):
        try:
            saved = json.loads(Path(SETTINGS_FILE).read_text(encoding="utf-8"))
        except Exception as e:
            log.warning("Aviso ao ler %s: %s", SETTINGS_FILE, e)
    with _SETTINGS_LOCK:
        for cam in CFG.get("cameras", []):
            cid = cam["id"]
            base = _default_cam_setting()
            if isinstance(saved.get(cid), dict):
                s = saved[cid]
                if isinstance(s.get("paused"), bool):
                    base["paused"] = s["paused"]
                if s.get("record_mode") in VALID_RECORD_MODES:
                    base["record_mode"] = s["record_mode"]
                if s.get("motion_sensitivity") in VALID_SENSITIVITIES:
                    base["motion_sensitivity"] = s["motion_sensitivity"]
            CAMERA_SETTINGS[cid] = base


def save_camera_settings():
    with _SETTINGS_LOCK:
        snap = {k: dict(v) for k, v in CAMERA_SETTINGS.items()}
    try:
        tmp = SETTINGS_FILE + ".tmp"
        Path(tmp).write_text(json.dumps(snap, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp, SETTINGS_FILE)
    except Exception as e:
        log.warning("Erro ao salvar %s: %s", SETTINGS_FILE, e)


def get_cam_setting(cam_id: str) -> dict:
    with _SETTINGS_LOCK:
        if cam_id not in CAMERA_SETTINGS:
            CAMERA_SETTINGS[cam_id] = _default_cam_setting()
        return dict(CAMERA_SETTINGS[cam_id])


def update_cam_setting(cam_id: str, **kwargs) -> dict:
    with _SETTINGS_LOCK:
        if cam_id not in CAMERA_SETTINGS:
            CAMERA_SETTINGS[cam_id] = _default_cam_setting()
        cur = CAMERA_SETTINGS[cam_id]
        if "paused" in kwargs and isinstance(kwargs["paused"], bool):
            cur["paused"] = kwargs["paused"]
        if "record_mode" in kwargs and kwargs["record_mode"] in VALID_RECORD_MODES:
            cur["record_mode"] = kwargs["record_mode"]
        if "motion_sensitivity" in kwargs and kwargs["motion_sensitivity"] in VALID_SENSITIVITIES:
            cur["motion_sensitivity"] = kwargs["motion_sensitivity"]
        res = dict(cur)
    save_camera_settings()
    return res


load_camera_settings()

DVR_STATE = {
    "recording_enabled": bool(CFG.get("record_enabled", True)),
    "local_used_mb": 0.0,
    "total_local_files": 0,
    "drive_configured": False,
    "drive_status": "unconfigured",  # unconfigured | ok | syncing | error
    "drive_used_mb": 0.0,
    "drive_uploaded": 0,
    "drive_pending": 0,
    "drive_last_ok": "",
    "drive_last_error": "",
    "started_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
}

_DRIVE_AUTH_STATE = {
    "running": False,
    "url": "",
    "message": "",
    "proc": None,
    "relay_srv": None,
}
_DRIVE_AUTH_LOCK = threading.Lock()


def is_rclone_configured() -> bool:
    if not RCLONE_REMOTE or ":" not in RCLONE_REMOTE:
        return False
    remote_name = RCLONE_REMOTE.split(":", 1)[0]
    if not os.path.isfile(RCLONE_CONF):
        return False
    try:
        txt = Path(RCLONE_CONF).read_text(encoding="utf-8", errors="ignore")
        return f"[{remote_name}]" in txt and "access_token" in txt
    except OSError:
        return False


def _invalidate_drive_list_cache():
    with _DRIVE_LIST_LOCK:
        _DRIVE_LIST_CACHE["ts"] = 0.0


def _cleanup_empty_dirs(base_dir: str):
    now = time.time()
    for root, dirs, files in os.walk(base_dir, topdown=False):
        if root == base_dir:
            continue
        if not dirs and not files:
            try:
                # Evita remover pasta recém-criada enquanto o gravador de movimento está movendo o .mp4
                if (now - os.path.getmtime(root)) > 60:
                    os.rmdir(root)
            except OSError:
                pass


def prune_play_cache(keep_paths=()):
    """Mantém /tmp/dvr_play_cache abaixo de PLAY_CACHE_MAX_MB para não encher o SSD."""
    max_bytes = int(PLAY_CACHE_MAX_MB * 1024 * 1024)
    keep_set = {os.path.realpath(p) for p in keep_paths if p}
    entries = []
    total = 0
    for fn in os.listdir(PLAY_CACHE_DIR):
        fp = os.path.join(PLAY_CACHE_DIR, fn)
        if not os.path.isfile(fp):
            continue
        try:
            st = os.stat(fp)
            entries.append((st.st_atime, st.st_size, fp))
            total += st.st_size
        except OSError:
            pass
    entries.sort(key=lambda x: x[0])
    while total > max_bytes and entries:
        _, sz, fp = entries.pop(0)
        if os.path.realpath(fp) in keep_set:
            continue
        try:
            os.remove(fp)
            total -= sz
        except OSError:
            pass


_INITIAL_SYNC_PROTECT = DELETE_AFTER_UPLOAD and is_rclone_configured()


def enforce_local_limit():
    max_bytes = int(LOCAL_MAX_GB * 1024 * 1024 * 1024)
    all_files = []
    total_bytes = 0
    for root, _, files in os.walk(RECORDINGS_DIR):
        for fn in files:
            if fn.endswith(".mp4"):
                fp = os.path.join(root, fn)
                try:
                    st = os.stat(fp)
                    all_files.append((st.st_mtime, st.st_size, fp))
                    total_bytes += st.st_size
                except OSError:
                    pass
    if not _INITIAL_SYNC_PROTECT:
        all_files.sort(key=lambda x: x[0])
        while total_bytes > max_bytes and all_files:
            _, sz, fp = all_files.pop(0)
            try:
                os.remove(fp)
                total_bytes -= sz
            except OSError:
                pass
        _cleanup_empty_dirs(RECORDINGS_DIR)
    DVR_STATE["local_used_mb"] = round(total_bytes / (1024 * 1024), 1)
    DVR_STATE["total_local_files"] = len(all_files)


def fetch_drive_recordings(force: bool = False):
    """Lista vídeos .mp4 no Google Drive com cache de 45s para resposta instantânea na UI."""
    if not is_rclone_configured():
        return []
    now = time.time()
    with _DRIVE_LIST_LOCK:
        if not force and (now - _DRIVE_LIST_CACHE["ts"]) < 45.0:
            return list(_DRIVE_LIST_CACHE["items"])
    try:
        out = subprocess.check_output(
            ["rclone", "--config", RCLONE_CONF, "lsjson", "-R", "--files-only", "--fast-list", RCLONE_REMOTE],
            stderr=subprocess.DEVNULL,
            timeout=60,
        ).decode("utf-8", errors="ignore")
        raw_items = [x for x in json.loads(out or "[]") if x.get("Name", "").endswith(".mp4")]
        parsed = []
        total_bytes = 0
        for it in raw_items:
            rel = str(it.get("Path", "")).replace("\\", "/").lstrip("/")
            fn = it.get("Name", os.path.basename(rel))
            parts = rel.split("/")
            cam = parts[0] if parts else "cam"
            day = parts[1] if len(parts) > 2 else fn[:10]
            m_time = re.search(r"_(\d{2})-(\d{2})-(\d{2})(?:_mov)?\.mp4$", fn)
            time_label = f"{m_time.group(1)}:{m_time.group(2)}:{m_time.group(3)}" if m_time else fn
            kind = "motion" if fn.endswith("_mov.mp4") else "continuous"
            sz = int(it.get("Size", 0))
            total_bytes += sz
            mod_s = str(it.get("ModTime", ""))
            try:
                mtime = datetime.fromisoformat(mod_s.replace("Z", "+00:00")).timestamp()
            except Exception:
                mtime = 0.0
            parsed.append({
                "mtime": mtime,
                "cam": cam,
                "day": day,
                "time_label": time_label,
                "kind": kind,
                "source": "drive",
                "rel_path": rel,
                "size_mb": round(sz / (1024 * 1024), 2),
            })
        DVR_STATE["drive_used_mb"] = round(total_bytes / (1024 * 1024), 1)
        with _DRIVE_LIST_LOCK:
            _DRIVE_LIST_CACHE["ts"] = time.time()
            _DRIVE_LIST_CACHE["items"] = parsed
        return parsed
    except Exception as e:
        log.warning("Aviso ao listar gravações do Google Drive: %s", e)
        with _DRIVE_LIST_LOCK:
            return list(_DRIVE_LIST_CACHE["items"])


def _ensure_local_or_fetch(rel_path: str) -> str:
    """Retorna caminho local se existir; caso contrário baixa do Google Drive sob demanda para o cache temporário."""
    local_fp = _safe_rec_path(rel_path)
    if os.path.isfile(local_fp):
        return local_fp
    if not is_rclone_configured():
        abort(404)
    key = hashlib.md5(rel_path.encode("utf-8")).hexdigest()[:16]
    dl_fp = os.path.join(PLAY_CACHE_DIR, f"dl_{key}.mp4")
    with _CONVERT_LOCK:
        if not os.path.isfile(dl_fp) or os.path.getsize(dl_fp) < 10_000:
            remote_file = f"{RCLONE_REMOTE.rstrip('/')}/{rel_path}"
            res = subprocess.run(
                ["rclone", "--config", RCLONE_CONF, "copyto", remote_file, dl_fp],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180,
            )
            if res.returncode != 0 or not os.path.isfile(dl_fp):
                raise FileNotFoundError(f"Não foi possível baixar do Google Drive: {(res.stdout or '').strip()[-160:]}")
        prune_play_cache(keep_paths=(dl_fp,))
    return dl_fp


def enforce_drive_limit():
    if not is_rclone_configured():
        return
    try:
        out = subprocess.check_output(
            ["rclone", "--config", RCLONE_CONF, "lsjson", "-R", "--files-only", "--fast-list", RCLONE_REMOTE],
            stderr=subprocess.DEVNULL,
            timeout=60,
        ).decode("utf-8", errors="ignore")
        items = [x for x in json.loads(out or "[]") if x.get("Name", "").endswith(".mp4")]
        total_bytes = sum(int(x.get("Size", 0)) for x in items)
        max_bytes = int(DRIVE_MAX_GB * 1024 * 1024 * 1024)
        if total_bytes > max_bytes:
            items.sort(key=lambda x: x.get("ModTime", ""))
            deleted_any = False
            for it in items:
                if total_bytes <= max_bytes:
                    break
                remote_file = f"{RCLONE_REMOTE.rstrip('/')}/{it['Path']}"
                subprocess.run(
                    ["rclone", "--config", RCLONE_CONF, "deletefile", "--drive-use-trash=false", remote_file],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=60,
                )
                total_bytes -= int(it.get("Size", 0))
                deleted_any = True
            if deleted_any:
                _invalidate_drive_list_cache()
        DVR_STATE["drive_used_mb"] = round(total_bytes / (1024 * 1024), 1)
    except Exception as e:
        log.warning("Aviso ao verificar limite no Google Drive: %s", e)


def check_drive_health() -> bool:
    """Testa conectividade real com o Google Drive via rclone about."""
    if not is_rclone_configured():
        DVR_STATE["drive_configured"] = False
        DVR_STATE["drive_status"] = "unconfigured"
        return False
    remote_root = RCLONE_REMOTE.split(":", 1)[0] + ":"
    try:
        res = subprocess.run(
            ["rclone", "--config", RCLONE_CONF, "about", remote_root],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20,
        )
        if res.returncode == 0:
            DVR_STATE["drive_configured"] = True
            DVR_STATE["drive_status"] = "ok"
            DVR_STATE["drive_last_ok"] = datetime.now().strftime("%H:%M:%S")
            DVR_STATE["drive_last_error"] = ""
            return True
        err = (res.stdout or "").strip().splitlines()
        msg = err[-1][:180] if err else f"exit {res.returncode}"
        DVR_STATE["drive_configured"] = True
        DVR_STATE["drive_status"] = "error"
        DVR_STATE["drive_last_error"] = msg
        log.warning("🔴 Health check Google Drive falhou: %s", msg)
        return False
    except Exception as e:
        DVR_STATE["drive_status"] = "error"
        DVR_STATE["drive_last_error"] = str(e)[:180]
        log.warning("🔴 Erro no health check Google Drive: %s", e)
        return False


def start_drive_oauth_flow():
    """Inicia rclone authorize 'drive' + relay 0.0.0.0:53683 -> 127.0.0.1:53682 para autenticar pelo navegador."""
    with _DRIVE_AUTH_LOCK:
        # Encerra sessão OAuth anterior se houver
        old_p = _DRIVE_AUTH_STATE.get("proc")
        if old_p and old_p.poll() is None:
            try:
                old_p.terminate()
            except Exception:
                pass
        old_srv = _DRIVE_AUTH_STATE.get("relay_srv")
        if old_srv:
            try:
                old_srv.close()
            except Exception:
                pass

        # Sobe relay TCP temporário 0.0.0.0:53683 -> 127.0.0.1:53682 (Docker mapeia host 127.0.0.1:53682 -> container 53683)
        relay_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        relay_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        relay_srv.bind(("0.0.0.0", 53683))
        relay_srv.listen(16)

        def relay_loop(srv_sock):
            while True:
                try:
                    cli, _ = srv_sock.accept()
                except OSError:
                    break

                def fwd(c=cli):
                    dst = None
                    try:
                        dst = socket.create_connection(("127.0.0.1", 53682), timeout=5)
                        t1 = threading.Thread(target=_pipe_raw, args=(c, dst), daemon=True)
                        t2 = threading.Thread(target=_pipe_raw, args=(dst, c), daemon=True)
                        t1.start()
                        t2.start()
                        t1.join()
                        t2.join()
                    except Exception:
                        pass
                    finally:
                        for so in (dst, c):
                            if so:
                                try:
                                    so.close()
                                except Exception:
                                    pass

                threading.Thread(target=fwd, daemon=True).start()

        threading.Thread(target=relay_loop, args=(relay_srv,), daemon=True).start()

        proc = subprocess.Popen(
            ["rclone", "authorize", "drive", "--auth-no-open-browser"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _DRIVE_AUTH_STATE.update({
            "running": True,
            "url": "",
            "message": "Gerando link de autorização Google...",
            "proc": proc,
            "relay_srv": relay_srv,
        })

    url_ready = threading.Event()

    def watch_auth():
        lines = []
        try:
            for line in proc.stdout:
                lines.append(line)
                m = re.search(r"(http://127\.0\.0\.1:53682/auth\S+)", line)
                if m and not _DRIVE_AUTH_STATE["url"]:
                    _DRIVE_AUTH_STATE["url"] = m.group(1)
                    _DRIVE_AUTH_STATE["message"] = "Clique no botão abaixo para autorizar no Google..."
                    url_ready.set()
            proc.wait(timeout=5)
            full_out = "".join(lines)
            m_tok = re.search(r"(\{.*\"access_token\".*\})", full_out, re.S)
            if m_tok:
                tok_raw = m_tok.group(1).strip()
                tok_json = json.dumps(json.loads(tok_raw[:tok_raw.find("}") + 1]), separators=(",", ":"))
                remote_name = RCLONE_REMOTE.split(":", 1)[0] if ":" in RCLONE_REMOTE else "gdrive"
                os.makedirs(os.path.dirname(RCLONE_CONF), exist_ok=True)
                Path(RCLONE_CONF).write_text(
                    f"[{remote_name}]\ntype = drive\nscope = drive\ntoken = {tok_json}\n",
                    encoding="utf-8",
                )
                log.info("✅ Google Drive autorizado pelo Dashboard! Token salvo em %s", RCLONE_CONF)
                _DRIVE_AUTH_STATE["message"] = "✅ Google Drive conectado! Testando..."
                if check_drive_health():
                    _DRIVE_AUTH_STATE["message"] = "✅ Google Drive conectado e validado!"
                    enforce_drive_limit()
                else:
                    _DRIVE_AUTH_STATE["message"] = "⚠️ Token salvo, mas falhou ao testar conexão."
            else:
                _DRIVE_AUTH_STATE["message"] = "❌ Autorização cancelada ou expirada."
        except Exception as e:
            _DRIVE_AUTH_STATE["message"] = f"❌ Erro na autorização: {e}"
        finally:
            _DRIVE_AUTH_STATE["running"] = False
            url_ready.set()
            try:
                relay_srv.close()
            except Exception:
                pass

    threading.Thread(target=watch_auth, daemon=True).start()
    url_ready.wait(timeout=8)
    return {
        "ok": bool(_DRIVE_AUTH_STATE["url"]),
        "url": _DRIVE_AUTH_STATE["url"],
        "message": _DRIVE_AUTH_STATE["message"],
    }


def rclone_upload_worker():
    global _INITIAL_SYNC_PROTECT
    last_prune = 0.0
    last_health = 0.0
    synced_existing = False
    while not STOP_EVENT.is_set():
        configured = is_rclone_configured()
        DVR_STATE["drive_configured"] = configured
        if not configured:
            _INITIAL_SYNC_PROTECT = False
            synced_existing = False
            DVR_STATE["drive_status"] = "unconfigured"
            STOP_EVENT.wait(8)
            continue

        now = time.time()
        # Health check periódico real a cada 120s (ou na primeira vez)
        if (now - last_health) > 120:
            ok_h = check_drive_health()
            last_health = time.time()
            if not ok_h:
                _INITIAL_SYNC_PROTECT = False
                STOP_EVENT.wait(20)
                continue

        # Assim que o Drive é conectado, envia (e apaga local se DELETE_AFTER_UPLOAD=true) os vídeos pendentes em /data/recordings
        if not synced_existing:
            try:
                DVR_STATE["drive_status"] = "syncing"
                action = "move" if DELETE_AFTER_UPLOAD else "copy"
                log.info("☁️ Google Drive detectado! Executando rclone %s das gravações locais pendentes...", action)
                cmd_sync = ["rclone", "--config", RCLONE_CONF, action, RECORDINGS_DIR, RCLONE_REMOTE, "--include", "*.mp4"]
                if DELETE_AFTER_UPLOAD:
                    cmd_sync.append("--delete-empty-src-dirs")
                res = subprocess.run(
                    cmd_sync,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1200,
                )
                if res.returncode == 0:
                    synced_existing = True
                    _INITIAL_SYNC_PROTECT = False
                    DVR_STATE["drive_status"] = "ok"
                    DVR_STATE["drive_last_ok"] = datetime.now().strftime("%H:%M:%S")
                    DVR_STATE["drive_last_error"] = ""
                    enforce_local_limit()
                    _invalidate_drive_list_cache()
                    enforce_drive_limit()
                    last_prune = time.time()
                    log.info("✅ Sincronização inicial (%s) com Google Drive concluída! Local agora: %.1f MB", action, DVR_STATE["local_used_mb"])
                else:
                    _INITIAL_SYNC_PROTECT = False
                    DVR_STATE["drive_status"] = "error"
                    DVR_STATE["drive_last_error"] = (res.stdout or "").strip()[-180:]
                    log.warning("🔴 Falha na sincronização inicial com Google Drive: %s", DVR_STATE["drive_last_error"])
            except Exception as e:
                _INITIAL_SYNC_PROTECT = False
                DVR_STATE["drive_status"] = "error"
                DVR_STATE["drive_last_error"] = str(e)[:180]

        item = None
        with _UPLOAD_LOCK:
            DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)
            if _UPLOAD_QUEUE:
                item = _UPLOAD_QUEUE.pop(0)
                DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)

        if item:
            local_fp, rel_path = item
            if os.path.isfile(local_fp):
                dest = f"{RCLONE_REMOTE.rstrip('/')}/{rel_path}"
                DVR_STATE["drive_status"] = "syncing"
                try:
                    res = subprocess.run(
                        ["rclone", "--config", RCLONE_CONF, "copyto", local_fp, dest],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        timeout=300,
                    )
                    if res.returncode == 0:
                        DVR_STATE["drive_uploaded"] += 1
                        DVR_STATE["drive_status"] = "ok"
                        DVR_STATE["drive_last_ok"] = datetime.now().strftime("%H:%M:%S")
                        DVR_STATE["drive_last_error"] = ""
                        if DELETE_AFTER_UPLOAD:
                            try:
                                os.remove(local_fp)
                            except OSError:
                                pass
                            enforce_local_limit()
                            log.info("☁️ Enviado p/ Google Drive e removido do disco local: %s", rel_path)
                        else:
                            log.info("☁️ Enviado para o Google Drive: %s", rel_path)
                        _invalidate_drive_list_cache()
                    else:
                        err = (res.stdout or "").strip()[-180:]
                        DVR_STATE["drive_status"] = "error"
                        DVR_STATE["drive_last_error"] = err
                        log.warning("🔴 Falha no rclone (%s): %s", rel_path, err)
                        # Recoloca na fila para tentar novamente quando a conexão voltar
                        with _UPLOAD_LOCK:
                            if len(_UPLOAD_QUEUE) < 100:
                                _UPLOAD_QUEUE.append(item)
                                DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)
                        STOP_EVENT.wait(20)
                except Exception as e:
                    DVR_STATE["drive_status"] = "error"
                    DVR_STATE["drive_last_error"] = str(e)[:180]
                    log.warning("🔴 Erro no upload rclone: %s", e)
                    with _UPLOAD_LOCK:
                        if len(_UPLOAD_QUEUE) < 100:
                            _UPLOAD_QUEUE.append(item)
                            DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)
                    STOP_EVENT.wait(20)

        now = time.time()
        if (now - last_prune) > 300:
            enforce_drive_limit()
            last_prune = now

        if not item:
            STOP_EVENT.wait(3)


def buffer_collector_worker():
    while not STOP_EVENT.is_set():
        moved_any = False
        for cam in CAMERAS:
            cam_id = cam["id"]
            cam_buf = os.path.join(BUFFER_DIR, cam_id)
            mp4s = sorted(glob.glob(os.path.join(cam_buf, "*.mp4")))
            if not mp4s:
                continue
            now = time.time()
            for idx, fp in enumerate(mp4s):
                is_last = idx == len(mp4s) - 1
                try:
                    age = now - os.path.getmtime(fp)
                    size = os.path.getsize(fp)
                except OSError:
                    continue
                proc_alive = (cam_id in DVR_PROCS and DVR_PROCS[cam_id].poll() is None)
                if (not is_last and age > 5) or (is_last and (not proc_alive and age > 3)) or (is_last and age > 90):
                    if size < 50_000:
                        try:
                            os.remove(fp)
                        except OSError:
                            pass
                        continue
                    fname = os.path.basename(fp)
                    day_folder = fname[:10] if len(fname) >= 10 else datetime.now().strftime("%Y-%m-%d")
                    dest_dir = os.path.join(RECORDINGS_DIR, cam_id, day_folder)
                    os.makedirs(dest_dir, exist_ok=True)
                    dest_fp = os.path.join(dest_dir, fname)
                    try:
                        shutil.move(fp, dest_fp)
                        rel = f"{cam_id}/{day_folder}/{fname}"
                        with _UPLOAD_LOCK:
                            _UPLOAD_QUEUE.append((dest_fp, rel))
                            DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)
                        moved_any = True
                    except Exception as e:
                        log.warning("Erro ao mover %s: %s", fname, e)

        if moved_any or DVR_STATE["local_used_mb"] == 0.0:
            enforce_local_limit()
        STOP_EVENT.wait(5)


# ==============================================================================
# Detector de Movimento (NumPy leve) + Gravador de Eventos HD com Pré/Pós-buffer
# ==============================================================================
def _read_pgm_gray(fp: str):
    """Lê arquivo PGM binário P5 (160x90) gravado atomicamente pelo FFmpeg."""
    try:
        raw = Path(fp).read_bytes()
    except OSError:
        return None
    if not raw.startswith(b"P5"):
        return None
    # Cabeçalho: P5\n160 90\n255\n (pode conter linhas de comentário #)
    pos = 2
    tokens = []
    n = len(raw)
    while len(tokens) < 3 and pos < n:
        while pos < n and raw[pos] in (9, 10, 13, 32):
            pos += 1
        if pos < n and raw[pos] == 35:  # '#'
            while pos < n and raw[pos] != 10:
                pos += 1
            continue
        start = pos
        while pos < n and raw[pos] not in (9, 10, 13, 32):
            pos += 1
        if pos > start:
            tokens.append(raw[start:pos])
    if len(tokens) < 3 or pos >= n:
        return None
    pos += 1  # pula 1 byte whitespace após maxval
    try:
        w, h = int(tokens[0]), int(tokens[1])
    except ValueError:
        return None
    expected = w * h
    if len(raw) - pos < expected:
        return None
    arr = np.frombuffer(raw, dtype=np.uint8, count=expected, offset=pos).reshape((h, w)).astype(np.float32)
    # Suavização box 3x3 vetorizada para filtrar ruído de sensor/chuva/IR
    padded = np.pad(arr, 1, mode="edge")
    blurred = (
        padded[0:-2, 0:-2] + padded[0:-2, 1:-1] + padded[0:-2, 2:]
        + padded[1:-1, 0:-2] + padded[1:-1, 1:-1] + padded[1:-1, 2:]
        + padded[2:, 0:-2] + padded[2:, 1:-1] + padded[2:, 2:]
    ) / 9.0
    return blurred


class MotionEventRecorder:
    """Detecta movimento via running average e concatena segmentos HD (.ts -> .mp4) com pré e pós-gravação."""

    def __init__(self, cam_id: str, cam_name: str):
        self.cam_id = cam_id
        self.cam_name = cam_name
        self.bg = None
        self.warmup = 0
        self.consec_hits = 0
        self.last_mtime = 0.0
        self.active_event_dir = None
        self.event_start_ts = 0.0
        self.last_motion_ts = 0.0
        self.copied_segs = set()
        self.event_seg_list = []
        self._lock = threading.Lock()

    def reset_background(self):
        with self._lock:
            self.bg = None
            self.warmup = 0
            self.consec_hits = 0
            self.last_mtime = 0.0

    def _list_closed_ring_segments(self):
        ring_dir = os.path.join(RING_DIR, self.cam_id)
        segs = sorted(glob.glob(os.path.join(ring_dir, "seg_*.ts")))
        # Exclui o segmento mais recente (que o FFmpeg ainda pode estar escrevendo)
        if len(segs) <= 1:
            return []
        return segs[:-1]

    def _copy_seg_to_event(self, seg_fp: str):
        base = os.path.basename(seg_fp)
        if base in self.copied_segs or not self.active_event_dir:
            return
        dst = os.path.join(self.active_event_dir, base)
        try:
            shutil.copy2(seg_fp, dst)
            self.copied_segs.add(base)
            self.event_seg_list.append(dst)
        except OSError:
            pass

    def _start_event(self, now: float):
        ev_tag = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        ev_dir = os.path.join(MOTION_EVENTS_DIR, self.cam_id, ev_tag)
        os.makedirs(ev_dir, exist_ok=True)
        self.active_event_dir = ev_dir
        self.event_start_ts = now
        self.last_motion_ts = now
        self.copied_segs = set()
        self.event_seg_list = []
        # Pré-movimento: captura os 2 últimos segmentos fechados (~8s antes do movimento!)
        for seg_fp in self._list_closed_ring_segments()[-2:]:
            self._copy_seg_to_event(seg_fp)
        log.info("🏃 [%s] Movimento detectado! Iniciando gravação de evento (%s)", self.cam_name, ev_tag)

    def finalize_event(self, reason: str = "fim do movimento"):
        with self._lock:
            if not self.active_event_dir:
                return
            # Captura qualquer segmento recém-fechado antes de finalizar
            for seg_fp in self._list_closed_ring_segments():
                self._copy_seg_to_event(seg_fp)
            ev_dir = self.active_event_dir
            seg_files = list(self.event_seg_list)
            ev_tag = os.path.basename(ev_dir)
            self.active_event_dir = None
            self.copied_segs = set()
            self.event_seg_list = []

        if self.cam_id in DVR_STATUS:
            DVR_STATUS[self.cam_id]["motion_recording"] = False

        if not seg_files:
            shutil.rmtree(ev_dir, ignore_errors=True)
            return

        # Concatena em background (sem travar a detecção das outras câmeras)
        def _mux():
            try:
                list_fp = os.path.join(ev_dir, "list.txt")
                with open(list_fp, "w", encoding="utf-8") as lf:
                    for sfp in seg_files:
                        if os.path.isfile(sfp) and os.path.getsize(sfp) > 10_000:
                            lf.write(f"file '{sfp}'\n")
                day_folder = ev_tag[:10]
                dest_dir = os.path.join(RECORDINGS_DIR, self.cam_id, day_folder)
                os.makedirs(dest_dir, exist_ok=True)
                fname = f"{ev_tag}_mov.mp4"
                dest_fp = os.path.join(dest_dir, fname)
                tmp_mp4 = os.path.join(ev_dir, "out.mp4")
                res = subprocess.run(
                    ["ffmpeg", "-y", "-nostdin", "-v", "error",
                     "-f", "concat", "-safe", "0", "-i", list_fp,
                     "-c", "copy", "-movflags", "+faststart", tmp_mp4],
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=60,
                )
                if res.returncode == 0 and os.path.isfile(tmp_mp4) and os.path.getsize(tmp_mp4) >= 50_000:
                    os.makedirs(dest_dir, exist_ok=True)
                    shutil.move(tmp_mp4, dest_fp)
                    sz_mb = round(os.path.getsize(dest_fp) / (1024 * 1024), 2)
                    rel = f"{self.cam_id}/{day_folder}/{fname}"
                    with _UPLOAD_LOCK:
                        _UPLOAD_QUEUE.append((dest_fp, rel))
                        DVR_STATE["drive_pending"] = len(_UPLOAD_QUEUE)
                    enforce_local_limit()
                    if self.cam_id in DVR_STATUS:
                        DVR_STATUS[self.cam_id]["motion_events"] = DVR_STATUS[self.cam_id].get("motion_events", 0) + 1
                    log.info("💾 [%s] Evento de movimento salvo (%s | %.2f MB | %s)", self.cam_name, fname, sz_mb, reason)
                else:
                    log.warning("[%s] Falha ao empacotar evento de movimento: %s", self.cam_name, (res.stderr or "")[:180])
            except Exception as e:
                log.warning("[%s] Erro ao salvar evento de movimento: %s", self.cam_name, e)
            finally:
                shutil.rmtree(ev_dir, ignore_errors=True)

        threading.Thread(target=_mux, daemon=True).start()

    def step(self):
        st = get_cam_setting(self.cam_id)
        if st["paused"] or st["record_mode"] != "motion":
            if self.active_event_dir:
                self.finalize_event("modo alterado/pausado")
            if self.cam_id in DVR_STATUS:
                DVR_STATUS[self.cam_id]["motion_detected"] = False
                DVR_STATUS[self.cam_id]["motion_recording"] = False
                DVR_STATUS[self.cam_id]["motion_pct"] = 0.0
            return

        pgm_fp = os.path.join(MOTION_DIR, self.cam_id, "latest.pgm")
        if not os.path.isfile(pgm_fp):
            return
        try:
            mt = os.path.getmtime(pgm_fp)
        except OSError:
            return
        if mt <= self.last_mtime:
            # Mesmo sem frame novo, verifica timeout de evento ativo
            if self.active_event_dir and (time.time() - self.last_motion_ts) > POST_MOTION_SECONDS:
                self.finalize_event("timeout sem frame")
            return
        self.last_mtime = mt

        frame = _read_pgm_gray(pgm_fp)
        if frame is None:
            return

        now = time.time()
        px_thresh, min_pct = SENSITIVITY_PARAMS.get(st["motion_sensitivity"], (25.0, 1.4))

        with self._lock:
            if self.bg is None or self.bg.shape != frame.shape:
                self.bg = frame.copy()
                self.warmup = 1
                self.consec_hits = 0
                return

            if self.warmup < 5:
                self.bg = 0.65 * self.bg + 0.35 * frame
                self.warmup += 1
                return

            diff = np.abs(frame - self.bg)
            changed_pct = float(np.mean(diff > px_thresh) * 100.0)

            # Filtro anti-troca brusca de iluminação/IR (>75% da imagem inteira mudou de uma vez)
            if changed_pct > 75.0:
                self.bg = 0.5 * self.bg + 0.5 * frame
                self.consec_hits = 0
                detected_now = False
            else:
                # Atualiza fundo suavemente (mais devagar durante movimento para não absorver a pessoa parada)
                alpha = 0.02 if self.active_event_dir else 0.10
                self.bg = (1.0 - alpha) * self.bg + alpha * frame
                if changed_pct >= min_pct:
                    self.consec_hits += 1
                else:
                    self.consec_hits = 0
                detected_now = (self.consec_hits >= 2)

            if self.cam_id in DVR_STATUS:
                DVR_STATUS[self.cam_id]["motion_pct"] = round(changed_pct, 2)
                DVR_STATUS[self.cam_id]["motion_detected"] = detected_now

            should_finalize = False
            finalize_reason = ""
            if detected_now:
                if not self.active_event_dir:
                    self._start_event(now)
                else:
                    self.last_motion_ts = now

            if self.active_event_dir:
                for seg_fp in self._list_closed_ring_segments():
                    self._copy_seg_to_event(seg_fp)
                if self.cam_id in DVR_STATUS:
                    DVR_STATUS[self.cam_id]["motion_recording"] = True
                if (now - self.last_motion_ts) >= POST_MOTION_SECONDS:
                    should_finalize = True
                    finalize_reason = "fim do movimento"
                elif (now - self.event_start_ts) >= MAX_MOTION_EVENT_SECONDS:
                    should_finalize = True
                    finalize_reason = "limite 5 min"

        if should_finalize:
            self.finalize_event(finalize_reason)


def motion_detector_worker():
    while not STOP_EVENT.is_set():
        for rec in list(MOTION_RECORDERS.values()):
            try:
                rec.step()
            except Exception as e:
                log.warning("Erro no detector de movimento (%s): %s", rec.cam_id, e)
        STOP_EVENT.wait(1.0)


# ==============================================================================
# Motor FFmpeg por Câmera (1 conexão RTSP -> HLS Ao Vivo + Gravação Contínua ou Movimento)
# ==============================================================================
def build_ffmpeg_cmd(cam, record_mode="continuous"):
    cam_id = cam["id"]
    cam_hls = os.path.join(HLS_DIR, cam_id)
    cam_buf = os.path.join(BUFFER_DIR, cam_id)
    cam_ring = os.path.join(RING_DIR, cam_id)
    cam_mot = os.path.join(MOTION_DIR, cam_id)
    for d in (cam_hls, cam_buf, cam_ring, cam_mot):
        os.makedirs(d, exist_ok=True)

    cmd = [
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "warning",
        "-rtsp_transport", "tcp",
    ]
    if not INCLUIR_AUDIO:
        # Evita SETUP do track2 (áudio), que causa 500 Internal Server Error em câmeras YooSee
        cmd += ["-allowed_media_types", "video"]
    cmd += [
        "-analyzeduration", "10000000",
        "-probesize", "10000000",
        "-timeout", "12000000",
        "-fflags", "+genpts+discardcorrupt",
        "-err_detect", "ignore_err",
        "-i", cam["rtsp_url"],
    ]

    # Output 1: HLS Ao Vivo para o navegador
    hls_out = ["-map", "0:v:0", "-max_muxing_queue_size", "1024"]
    if MODO_AO_VIVO == "zero_cpu_hevc":
        hls_out += ["-c:v", "copy"]
        seg_ext = "m4s"
        hls_extra = ["-hls_segment_type", "fmp4", "-hls_fmp4_init_filename", "init.mp4"]
    else:
        hls_out += [
            "-vf", "scale='min(720,iw)':-2",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
            "-crf", "28", "-r", "12", "-g", "24", "-threads", "1", "-pix_fmt", "yuv420p",
        ]
        seg_ext = "ts"
        hls_extra = []

    if INCLUIR_AUDIO:
        hls_out += ["-map", "0:a:0?", "-c:a", "aac", "-ar", "16000", "-b:a", "32k", "-ac", "1"]
    else:
        hls_out += ["-an"]

    hls_out += [
        "-f", "hls",
        "-hls_time", "2",
        "-hls_list_size", "8",
        "-hls_flags", "delete_segments+append_list+omit_endlist+temp_file",
    ] + hls_extra + [
        "-hls_segment_filename", os.path.join(cam_hls, f"seg_%05d.{seg_ext}"),
        os.path.join(cam_hls, "index.m3u8"),
    ]
    cmd += hls_out

    # Output 2A: Gravação Contínua (blocos MP4 de 5 min em HD original)
    if record_mode == "continuous":
        rec_out = ["-map", "0:v:0", "-max_muxing_queue_size", "1024", "-c:v", "copy"]
        if INCLUIR_AUDIO:
            rec_out += ["-map", "0:a:0?", "-c:a", "aac", "-ar", "16000", "-b:a", "48k", "-ac", "1"]
        else:
            rec_out += ["-an"]
        rec_out += [
            "-f", "segment",
            "-segment_time", str(DURACAO_BLOCO_SEGUNDOS),
            "-reset_timestamps", "1",
            "-strftime", "1",
            "-segment_format_options", "movflags=+faststart",
            os.path.join(cam_buf, "%Y-%m-%d_%H-%M-%S.mp4"),
        ]
        cmd += rec_out

    # Output 2B + 3: Modo Movimento -> Ring Buffer HD original (.ts 4s, ~0% CPU) + Frame cinza 160x90 @ 1fps
    elif record_mode == "motion":
        ring_out = ["-map", "0:v:0", "-max_muxing_queue_size", "1024", "-c:v", "copy"]
        if INCLUIR_AUDIO:
            ring_out += ["-map", "0:a:0?", "-c:a", "aac", "-ar", "16000", "-b:a", "48k", "-ac", "1"]
        else:
            ring_out += ["-an"]
        ring_out += [
            "-f", "hls",
            "-hls_time", "4",
            "-hls_list_size", "6",
            "-hls_flags", "delete_segments+omit_endlist+temp_file",
            "-hls_segment_filename", os.path.join(cam_ring, "seg_%06d.ts"),
            os.path.join(cam_ring, "ring.m3u8"),
        ]
        cmd += ring_out

        mot_out = [
            "-map", "0:v:0",
            "-vf", "fps=1,scale=160:90,format=gray",
            "-an",
            "-atomic_writing", "1",
            "-update", "1",
            "-y",
            os.path.join(cam_mot, "latest.pgm"),
        ]
        cmd += mot_out

    return cmd


def camera_watchdog(cam):
    cam_id = cam["id"]
    enc_pass = quote(CAMERA_PASSWORD, safe="")
    init_set = get_cam_setting(cam_id)
    DVR_STATUS[cam_id] = {
        "name": cam["name"],
        "state": "pausada" if init_set["paused"] else "iniciando",
        "restarts": 0,
        "stream_gen": 0,
        "last_error": "",
        "recording": init_set["record_mode"] != "off",
        "record_mode": init_set["record_mode"],
        "paused": init_set["paused"],
        "motion_sensitivity": init_set["motion_sensitivity"],
        "motion_detected": False,
        "motion_recording": False,
        "motion_pct": 0.0,
        "motion_events": 0,
    }
    consecutive_fails = 0

    while not STOP_EVENT.is_set():
        st = get_cam_setting(cam_id)
        DVR_STATUS[cam_id]["paused"] = st["paused"]
        DVR_STATUS[cam_id]["record_mode"] = st["record_mode"]
        DVR_STATUS[cam_id]["motion_sensitivity"] = st["motion_sensitivity"]
        DVR_STATUS[cam_id]["recording"] = (not st["paused"]) and (st["record_mode"] != "off")

        # Se a câmera está pausada pelo usuário: ZERO tentativas de reconexão e ZERO CPU!
        if st["paused"]:
            DVR_STATUS[cam_id]["state"] = "pausada"
            DVR_STATUS[cam_id]["last_error"] = ""
            DVR_STATUS[cam_id]["motion_detected"] = False
            DVR_STATUS[cam_id]["motion_recording"] = False
            DVR_STATUS[cam_id]["motion_pct"] = 0.0
            rec_obj = MOTION_RECORDERS.get(cam_id)
            if rec_obj:
                rec_obj.finalize_event("câmera pausada")
                rec_obj.reset_background()
            for clean_dir in (os.path.join(HLS_DIR, cam_id), os.path.join(RING_DIR, cam_id)):
                for old_f in glob.glob(os.path.join(clean_dir, "*")):
                    try:
                        os.remove(old_f)
                    except OSError:
                        pass
            STOP_EVENT.wait(1.0)
            continue

        rec_mode = st["record_mode"]
        DVR_STATUS[cam_id]["state"] = "conectando"

        cam_hls = os.path.join(HLS_DIR, cam_id)
        cam_ring = os.path.join(RING_DIR, cam_id)
        for clean_dir in (cam_hls, cam_ring):
            for old_f in glob.glob(os.path.join(clean_dir, "*")):
                try:
                    os.remove(old_f)
                except OSError:
                    pass
        rec_obj = MOTION_RECORDERS.get(cam_id)
        if rec_obj:
            rec_obj.reset_background()

        cmd = build_ffmpeg_cmd(cam, record_mode=rec_mode)
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        DVR_PROCS[cam_id] = proc

        last_err = []

        def read_stderr(p, buf):
            for line in p.stderr:
                line = line.strip()
                if line:
                    clean = line.replace(enc_pass, "***") if enc_pass else line
                    if CAMERA_PASSWORD:
                        clean = clean.replace(CAMERA_PASSWORD, "***")
                    buf.append(clean)
                    if len(buf) > 4:
                        buf.pop(0)

        threading.Thread(target=read_stderr, args=(proc, last_err), daemon=True).start()

        start_ts = time.time()
        online_since = 0.0
        became_online = False
        intentional_stop = False
        while proc.poll() is None and not STOP_EVENT.is_set():
            cur_st = get_cam_setting(cam_id)
            DVR_STATUS[cam_id]["motion_sensitivity"] = cur_st["motion_sensitivity"]
            if cur_st["paused"] or cur_st["record_mode"] != rec_mode:
                intentional_stop = True
                log.info("[%s] Alteração individual aplicada (paused=%s, record_mode=%s)", cam["name"], cur_st["paused"], cur_st["record_mode"])
                proc.send_signal(signal.SIGINT)
                break
            m3u8 = os.path.join(cam_hls, "index.m3u8")
            if os.path.exists(m3u8) and (time.time() - os.path.getmtime(m3u8)) < 18:
                DVR_STATUS[cam_id]["state"] = "online"
                DVR_STATUS[cam_id]["last_error"] = ""
                if not became_online:
                    became_online = True
                    online_since = time.time()
                    DVR_STATUS[cam_id]["stream_gen"] = DVR_STATUS[cam_id].get("stream_gen", 0) + 1
                elif (time.time() - online_since) > 20:
                    consecutive_fails = 0
            elif (time.time() - start_ts) > 35:
                DVR_STATUS[cam_id]["state"] = "reconectando"
                DVR_STATUS[cam_id]["last_error"] = "Stream sem novos frames há 35s"
                proc.send_signal(signal.SIGINT)
                break
            time.sleep(1.5)

        if proc.poll() is None:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

        if rec_obj:
            rec_obj.finalize_event("stream reiniciado")

        if STOP_EVENT.is_set():
            DVR_STATUS[cam_id]["state"] = "parado"
            break

        if intentional_stop:
            # Reinicia imediatamente no novo modo ou entra em pausa sem contar como erro
            consecutive_fails = 0
            continue

        DVR_STATUS[cam_id]["restarts"] += 1
        consecutive_fails += 1
        if last_err:
            err_joined = " | ".join(last_err[-2:])[:220]
            DVR_STATUS[cam_id]["last_error"] = err_joined
            log.warning("[%s] FFmpeg saiu (reconexão #%d): %s", cam["name"], DVR_STATUS[cam_id]["restarts"], err_joined)
        DVR_STATUS[cam_id]["state"] = "reconectando"
        # Backoff inteligente: espera apenas 2s em quedas pontuais; só sobe para 30s após 3 falhas consecutivas (lockout)
        wait_s = 30 if (cam.get("protocol") == "dvrip" and consecutive_fails >= 3) else 2
        deadline_w = time.time() + wait_s
        while time.time() < deadline_w and not STOP_EVENT.is_set():
            if get_cam_setting(cam_id)["paused"]:
                break
            STOP_EVENT.wait(1.0)


# ==============================================================================
# Inicialização das Câmeras (Proxies YooSee + go2rtc ICSee + Watchdogs)
# ==============================================================================
def init_cameras():
    global GO2RTC_PROC
    wait_for_warp()
    go2rtc_streams = {}

    for cam in CFG.get("cameras", []):
        if not cam.get("enabled", True):
            continue
        proto = cam.get("protocol", "yoosee").lower()
        raw_pass = cam.get("password", CAMERA_PASSWORD)

        if proto == "dvrip":
            u_ok, p_ok, auth_status = dvrip_probe_credentials(cam["host"], cam["port"], cam["user"], raw_pass)
            subtype = "0" if QUALIDADE_STREAM == "onvif1" else "1"
            if auth_status == "ok" and p_ok == "":
                log.warning("⚠️ SEGURANÇA: '%s' (%s:%s) conectou SEM SENHA (user='%s')!", cam["name"], cam["host"], cam["port"], u_ok)
            elif auth_status == "ok":
                log.info("✅ DVRIP autenticado em '%s' (user='%s')", cam["name"], u_ok)
            elif auth_status == "locked":
                log.warning("🔒 '%s' está em lockout (Ret=206). Reinicie a câmera no app ICSee; o DVR vai tentar novamente automaticamente.", cam["name"])
            else:
                log.warning("⚠️ DVRIP não respondeu no probe inicial em '%s' (%s:%s)", cam["name"], cam["host"], cam["port"])

            tunnel_port = start_local_tunnel(cam["host"], cam["port"], yoosee_rtsp_fix=False)
            enc_u = quote(u_ok, safe="")
            enc_p = quote(p_ok, safe="")
            go2rtc_streams[cam["id"]] = f"dvrip://{enc_u}:{enc_p}@127.0.0.1:{tunnel_port}?channel=0&subtype={subtype}"
            rtsp_url = f"rtsp://127.0.0.1:8554/{cam['id']}"
            PTZ_CONTROLLERS[cam["id"]] = DvripPTZ(cam["host"], cam["port"], u_ok, p_ok)
            CAMERAS.append({**cam, "user": u_ok, "rtsp_url": rtsp_url, "init_locked": (auth_status == "locked")})
        else:
            proxy_port = start_local_tunnel(cam["host"], cam["port"], yoosee_rtsp_fix=True)
            enc_p = quote(raw_pass, safe="")
            path = cam.get("path", QUALIDADE_STREAM)
            rtsp_url = f"rtsp://{cam['user']}:{enc_p}@127.0.0.1:{proxy_port}/{path}"
            if cam.get("onvif_port"):
                PTZ_CONTROLLERS[cam["id"]] = YooseePTZ(cam["host"], cam["onvif_port"], cam["user"], raw_pass)
            CAMERAS.append({**cam, "path": path, "rtsp_url": rtsp_url})
            log.info("✅ Proxy YooSee pronto para '%s' (%s:%s -> 127.0.0.1:%s/%s)", cam["name"], cam["host"], cam["port"], proxy_port, path)

    if go2rtc_streams:
        yaml_lines = ["api:", "  listen: '127.0.0.1:1984'", "rtsp:", "  listen: '127.0.0.1:8554'", "log:", "  level: error", "streams:"]
        for cid, src in go2rtc_streams.items():
            yaml_lines.append(f'  {cid}: "{src}"')
        Path("/tmp/go2rtc.yaml").write_text("\n".join(yaml_lines) + "\n", encoding="utf-8")
        try:
            if os.path.isfile(GO2RTC_LOG_FILE) and os.path.getsize(GO2RTC_LOG_FILE) > 2 * 1024 * 1024:
                os.replace(GO2RTC_LOG_FILE, GO2RTC_LOG_FILE + ".1")
        except OSError:
            pass
        go2rtc_log_fh = open(GO2RTC_LOG_FILE, "a", encoding="utf-8")
        GO2RTC_PROC = subprocess.Popen(
            ["go2rtc", "-config", "/tmp/go2rtc.yaml"],
            stdout=go2rtc_log_fh,
            stderr=subprocess.STDOUT,
        )
        time.sleep(2.0)
        log.info("✅ go2rtc iniciado para %d câmera(s) ICSee/DVRIP (log em %s)", len(go2rtc_streams), GO2RTC_LOG_FILE)

    for cam in CAMERAS:
        MOTION_RECORDERS[cam["id"]] = MotionEventRecorder(cam["id"], cam["name"])
        threading.Thread(target=camera_watchdog, args=(cam,), daemon=True).start()
        time.sleep(1.2)

    threading.Thread(target=motion_detector_worker, daemon=True).start()
    threading.Thread(target=buffer_collector_worker, daemon=True).start()
    threading.Thread(target=rclone_upload_worker, daemon=True).start()
    threading.Thread(target=cloudflared_worker, daemon=True).start()
    log.info("🚀 DVR Virtual pronto em http://localhost:%d (%d câmeras)", PORT, len(CAMERAS))


# ==============================================================================
# Acesso Remoto (Cloudflare Tunnel) + Links Seguros com Token + QR Code
# ==============================================================================
TUNNEL_STATE = {
    "enabled": TUNNEL_ENABLED,
    "status": "starting" if TUNNEL_ENABLED else "off",  # off | starting | online | error
    "public_url": CLOUDFLARE_PUBLIC_URL,
    "mode": "named" if CLOUDFLARE_TUNNEL_TOKEN else "quick",
    "last_error": "",
}
_TUNNEL_LOCK = threading.Lock()
_TUNNEL_PROC = None

_SHARES_LOCK = threading.Lock()
SHARES = {}


def load_shares():
    global SHARES
    if not os.path.isfile(SHARES_FILE):
        return
    try:
        raw = json.loads(Path(SHARES_FILE).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            with _SHARES_LOCK:
                SHARES = raw
            log.info("🔑 %d link(s) de compartilhamento carregado(s) de %s", len(SHARES), SHARES_FILE)
    except Exception as e:
        log.warning("Aviso ao carregar shares.json: %s", e)


def save_shares():
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        tmp = SHARES_FILE + ".tmp"
        with _SHARES_LOCK:
            data = json.dumps(SHARES, indent=2, ensure_ascii=False)
        Path(tmp).write_text(data, encoding="utf-8")
        os.replace(tmp, SHARES_FILE)
    except Exception as e:
        log.warning("Aviso ao salvar shares.json: %s", e)


load_shares()


def _cam_label_for_scope(scope: str) -> str:
    if scope == "all":
        return "Todas as câmeras"
    for c in CAMERAS:
        if c["id"] == scope:
            return c["name"]
    for c in CFG.get("cameras", []):
        if c.get("id") == scope:
            return c.get("name", scope)
    return scope


def create_share(scope: str, allow_ptz: bool = False, ttl_hours: float = 0.0, label: str = "") -> dict:
    valid_ids = {c["id"] for c in CAMERAS} | {c.get("id") for c in CFG.get("cameras", [])}
    if scope != "all" and scope not in valid_ids:
        raise ValueError("Câmera inválida")
    token = secrets.token_urlsafe(18)
    now = time.time()
    expires_at = (now + float(ttl_hours) * 3600.0) if (ttl_hours and float(ttl_hours) > 0) else None
    item = {
        "token": token,
        "scope": scope,
        "allow_ptz": bool(allow_ptz),
        "label": (label or _cam_label_for_scope(scope)).strip()[:60],
        "created_at": now,
        "expires_at": expires_at,
    }
    with _SHARES_LOCK:
        SHARES[token] = item
    save_shares()
    log.info("📱 Novo link QR criado: %s (scope=%s, ptz=%s, ttl=%sh)", item["label"], scope, allow_ptz, ttl_hours or "∞")
    return item


def get_valid_share(token: str):
    if not token:
        return None
    with _SHARES_LOCK:
        item = SHARES.get(token)
        if not item:
            return None
        exp = item.get("expires_at")
        if exp is not None and time.time() >= exp:
            return None
        return dict(item)


def revoke_share(token: str) -> bool:
    with _SHARES_LOCK:
        removed = SHARES.pop(token, None)
    if removed:
        save_shares()
        log.info("🗑️ Link QR revogado: %s (scope=%s)", removed.get("label"), removed.get("scope"))
        return True
    return False


def format_share_item(item: dict, local_origin: str) -> dict:
    token = item["token"]
    pub_base = TUNNEL_STATE.get("public_url", "").rstrip("/")
    exp = item.get("expires_at")
    now = time.time()
    if exp is None:
        exp_label = "Sem expiração"
        expired = False
    elif now >= exp:
        exp_label = "Expirado"
        expired = True
    else:
        rem_h = (exp - now) / 3600.0
        if rem_h < 1.0:
            exp_label = f"Expira em {max(1, int(rem_h * 60))} min"
        elif rem_h < 48.0:
            exp_label = f"Expira em {round(rem_h, 1)} h"
        else:
            exp_label = f"Expira em {round(rem_h / 24.0, 1)} d"
        expired = False
    return {
        "token": token,
        "scope": item["scope"],
        "scope_name": _cam_label_for_scope(item["scope"]),
        "label": item.get("label") or _cam_label_for_scope(item["scope"]),
        "allow_ptz": bool(item.get("allow_ptz", False)),
        "created_at": item.get("created_at", 0),
        "expires_at": exp,
        "expires_label": exp_label,
        "expired": expired,
        "public_url": f"{pub_base}/w/{token}" if pub_base else "",
        "local_url": f"{local_origin.rstrip('/')}/w/{token}",
        "qr_svg_url": f"/api/qr/{token}.svg",
    }


def _stop_tunnel_proc():
    global _TUNNEL_PROC
    with _TUNNEL_LOCK:
        p = _TUNNEL_PROC
        _TUNNEL_PROC = None
    if p and p.poll() is None:
        try:
            p.terminate()
            p.wait(timeout=4)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass


def set_tunnel_enabled(enabled: bool):
    TUNNEL_STATE["enabled"] = bool(enabled)
    if not enabled:
        _stop_tunnel_proc()
        TUNNEL_STATE["status"] = "off"
        if not CLOUDFLARE_TUNNEL_TOKEN:
            TUNNEL_STATE["public_url"] = ""
        TUNNEL_STATE["last_error"] = ""
        log.info("🌐 Cloudflare Tunnel desativado pelo usuário.")
    else:
        TUNNEL_STATE["status"] = "starting"
        TUNNEL_STATE["last_error"] = ""
        log.info("🌐 Cloudflare Tunnel ativado pelo usuário.")


def cloudflared_worker():
    global _TUNNEL_PROC
    url_re = re.compile(r"(https://[a-zA-Z0-9-]+\.trycloudflare\.com)")
    while not STOP_EVENT.is_set():
        if not TUNNEL_STATE["enabled"]:
            _stop_tunnel_proc()
            TUNNEL_STATE["status"] = "off"
            STOP_EVENT.wait(1.0)
            continue

        if not shutil.which("cloudflared"):
            TUNNEL_STATE["status"] = "error"
            TUNNEL_STATE["last_error"] = "Binário cloudflared não encontrado no container"
            STOP_EVENT.wait(15.0)
            continue

        TUNNEL_STATE["status"] = "starting"
        TUNNEL_STATE["last_error"] = ""
        if CLOUDFLARE_TUNNEL_TOKEN:
            TUNNEL_STATE["mode"] = "named"
            TUNNEL_STATE["public_url"] = CLOUDFLARE_PUBLIC_URL
            cmd = ["cloudflared", "tunnel", "--no-autoupdate", "--protocol", "http2", "run", "--token", CLOUDFLARE_TUNNEL_TOKEN]
        else:
            TUNNEL_STATE["mode"] = "quick"
            TUNNEL_STATE["public_url"] = ""
            cmd = ["cloudflared", "tunnel", "--no-autoupdate", "--protocol", "http2", "--url", f"http://127.0.0.1:{PORT}"]

        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            with _TUNNEL_LOCK:
                _TUNNEL_PROC = proc
            last_lines = []
            for line in proc.stdout:
                s = line.strip()
                if not s:
                    continue
                last_lines.append(s)
                if len(last_lines) > 8:
                    last_lines.pop(0)
                if not CLOUDFLARE_TUNNEL_TOKEN:
                    m = url_re.search(s)
                    if m and TUNNEL_STATE["public_url"] != m.group(1):
                        TUNNEL_STATE["public_url"] = m.group(1)
                        TUNNEL_STATE["status"] = "online"
                        TUNNEL_STATE["last_error"] = ""
                        log.info("🌐 Acesso remoto Cloudflare Tunnel online: %s", TUNNEL_STATE["public_url"])
                else:
                    if "Registered tunnel connection" in s and TUNNEL_STATE["status"] != "online":
                        TUNNEL_STATE["status"] = "online"
                        TUNNEL_STATE["last_error"] = ""
                        log.info("🌐 Cloudflare Named Tunnel conectado (%s)", TUNNEL_STATE["public_url"] or "domínio configurado")
                if not TUNNEL_STATE["enabled"] or STOP_EVENT.is_set():
                    break
            proc.wait(timeout=5)
            if TUNNEL_STATE["enabled"] and not STOP_EVENT.is_set():
                err_msg = last_lines[-1][:180] if last_lines else f"exit {proc.returncode}"
                TUNNEL_STATE["status"] = "error"
                TUNNEL_STATE["last_error"] = err_msg
                log.warning("⚠️ Cloudflare Tunnel encerrou (%s) — reconectando em 8s...", err_msg)
        except Exception as e:
            if TUNNEL_STATE["enabled"] and not STOP_EVENT.is_set():
                TUNNEL_STATE["status"] = "error"
                TUNNEL_STATE["last_error"] = str(e)[:180]
                log.warning("⚠️ Erro no Cloudflare Tunnel: %s", e)
        finally:
            _stop_tunnel_proc()

        for _ in range(8):
            if STOP_EVENT.is_set() or not TUNNEL_STATE["enabled"]:
                break
            STOP_EVENT.wait(1.0)


# ==============================================================================
# Servidor Web (Flask) — Mosaico Ao Vivo + PTZ 360° + Player + Status Drive
# ==============================================================================
app = Flask(__name__)


def _is_external_request() -> bool:
    if request.headers.get("Cf-Connecting-Ip") or request.headers.get("Cf-Ray"):
        return True
    host = (request.host or "").split(":")[0].lower()
    if host not in ("localhost", "127.0.0.1", "::1") and not host.startswith(("192.168.", "10.", "172.")):
        return True
    return False


def require_auth(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if WEB_PASSWORD:
            auth = request.authorization
            if not auth or auth.username != "admin" or auth.password != WEB_PASSWORD:
                return Response(
                    "Acesso restrito ao DVR.", 401,
                    {"WWW-Authenticate": 'Basic realm="DVR Virtual"'},
                )
        elif _is_external_request():
            return Response(
                "<!DOCTYPE html><html lang='pt-BR'><head><meta charset='UTF-8'>"
                "<meta name='viewport' content='width=device-width,initial-scale=1'>"
                "<title>Acesso Restrito — DVR Virtual</title>"
                "<style>body{font-family:system-ui,sans-serif;background:#0d1117;color:#e6edf3;"
                "display:flex;align-items:center;justify-content:center;min-height:100vh;padding:20px;text-align:center;}"
                ".box{max-width:420px;background:#161b22;border:1px solid #30363d;border-radius:12px;padding:24px;}</style></head>"
                "<body><div class='box'><h2>🔒 Painel Administrativo Protegido</h2>"
                "<p style='color:#8b949e;margin-top:10px;line-height:1.5'>O acesso externo ao painel completo está bloqueado.<br>"
                "Escaneie um <b>QR Code</b> válido gerado no DVR para visualizar as câmeras no celular.</p></div></body></html>",
                403,
                mimetype="text/html",
            )
        return fn(*args, **kwargs)
    return wrapper


def _safe_rec_path(rel_path):
    base = os.path.realpath(RECORDINGS_DIR)
    full = os.path.realpath(os.path.join(base, rel_path))
    if not (full == base or full.startswith(base + os.sep)):
        abort(403)
    return full


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>DVR Virtual Local — 5 Câmeras</title>
  <script src="https://cdn.jsdelivr.net/npm/hls.js@1.5.13/dist/hls.min.js"></script>
  <style>
    :root { --bg: #0d1117; --card: #161b22; --border: #30363d; --text: #e6edf3; --muted: #8b949e; --green: #3fb950; --red: #f85149; --yellow: #d29922; --blue: #58a6ff; }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); min-height: 100vh; }
    header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; padding: 14px 20px; background: var(--card); border-bottom: 1px solid var(--border); position: sticky; top: 0; z-index: 10; }
    header h1 { font-size: 1.1rem; display: flex; align-items: center; gap: 8px; }
    .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; font-size: 0.84rem; }
    .pill { padding: 5px 10px; border-radius: 999px; background: #21262d; border: 1px solid var(--border); color: var(--muted); }
    .pill.ok { border-color: rgba(63,185,80,0.45); color: var(--green); }
    .pill.sync { border-color: rgba(88,166,255,0.55); color: var(--blue); }
    .pill.warn { border-color: rgba(210,153,34,0.45); color: var(--yellow); }
    .pill.err { border-color: rgba(248,81,73,0.7); background: rgba(248,81,73,0.14); color: #ff7b72; font-weight: 600; animation: pulseErr 2s infinite; }
    @keyframes pulseErr { 0%,100% { opacity: 1; } 50% { opacity: 0.65; } }
    .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 6px; vertical-align: middle; }
    .dot.ok { background: var(--green); box-shadow: 0 0 6px var(--green); }
    .dot.sync { background: var(--blue); box-shadow: 0 0 6px var(--blue); }
    .dot.warn { background: var(--yellow); }
    .dot.err { background: var(--red); box-shadow: 0 0 8px var(--red); }
    .btn { cursor: pointer; border: 1px solid var(--border); background: #21262d; color: var(--text); padding: 6px 12px; border-radius: 6px; font-size: 0.84rem; transition: 0.15s; text-decoration: none; display: inline-flex; align-items: center; gap: 4px; }
    .btn:hover { background: #30363d; }
    .btn.primary { border-color: var(--blue); color: var(--blue); }
    .btn.danger { border-color: rgba(248,81,73,0.5); color: #ff7b72; }
    .btn.rec-on { border-color: var(--red); color: #ff7b72; }
    .btn.rec-off { border-color: var(--green); color: var(--green); }
    main { padding: 16px; max-width: 1700px; margin: 0 auto; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 16px; }
    .cam-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; display: flex; flex-direction: column; }
    .cam-header { display: flex; align-items: center; justify-content: space-between; padding: 10px 14px; border-bottom: 1px solid var(--border); font-size: 0.92rem; }
    .badge { font-size: 0.72rem; font-weight: 700; padding: 3px 8px; border-radius: 999px; text-transform: uppercase; }
    .badge.online { background: rgba(63,185,80,0.18); color: var(--green); }
    .badge.conectando, .badge.reconectando, .badge.iniciando { background: rgba(210,153,34,0.18); color: var(--yellow); }
    .badge.parado { background: rgba(248,81,73,0.18); color: var(--red); }
    .badge.pausada { background: rgba(139,148,158,0.22); color: #c9d1d9; }
    .badge.motion { background: rgba(240,136,62,0.24); color: #ffa657; border: 1px solid rgba(240,136,62,0.6); animation: pulseErr 1.2s infinite; }
    .badge.mrec { background: rgba(248,81,73,0.24); color: #ff7b72; border: 1px solid rgba(248,81,73,0.6); }
    .cam-badges { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
    .video-wrap { position: relative; background: #000; aspect-ratio: 16 / 9; width: 100%; }
    .paused-overlay { display: none; position: absolute; inset: 0; background: rgba(13,17,23,0.88); color: var(--muted); flex-direction: column; align-items: center; justify-content: center; gap: 8px; font-size: 0.88rem; text-align: center; padding: 16px; }
    .cam-ctrl-bar { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 6px; padding: 8px 12px; background: #12171f; border-top: 1px solid var(--border); font-size: 0.78rem; }
    .seg-group { display: inline-flex; border: 1px solid var(--border); border-radius: 6px; overflow: hidden; }
    .seg-btn { cursor: pointer; border: none; border-right: 1px solid var(--border); background: #1c2128; color: var(--muted); padding: 4px 8px; font-size: 0.76rem; transition: 0.15s; }
    .seg-btn:last-child { border-right: none; }
    .seg-btn:hover { background: #2d333b; color: var(--text); }
    .seg-btn.active-off { background: #30363d; color: var(--text); font-weight: 600; }
    .seg-btn.active-motion { background: rgba(240,136,62,0.25); color: #ffa657; font-weight: 600; }
    .seg-btn.active-continuous { background: rgba(248,81,73,0.25); color: #ff7b72; font-weight: 600; }
    .mini-sel { background: #21262d; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 3px 6px; font-size: 0.75rem; cursor: pointer; }
    .btn.sm { padding: 4px 8px; font-size: 0.76rem; }
    .tag.mov { color: #ffa657; border-color: rgba(240,136,62,0.45); background: rgba(240,136,62,0.12); }
    video { width: 100%; height: 100%; object-fit: contain; background: #000; display: block; }
    .cam-footer { display: flex; justify-content: space-between; align-items: center; padding: 8px 14px; font-size: 0.78rem; color: var(--muted); gap: 8px; }
    .ptz-bar { display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 8px 14px; background: #11161d; border-top: 1px solid var(--border); }
    .ptz-pad { display: flex; align-items: center; gap: 5px; }
    .ptz-btn { cursor: pointer; border: 1px solid var(--border); background: #21262d; color: var(--text); width: 34px; height: 30px; border-radius: 6px; font-size: 0.95rem; display: inline-flex; align-items: center; justify-content: center; user-select: none; }
    .ptz-btn:hover { background: #30363d; border-color: var(--blue); }
    .ptz-btn:active { background: var(--blue); color: #000; }
    .ptz-msg { font-size: 0.74rem; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .section-head { margin: 28px 0 12px; display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; }
    .section-head h2 { font-size: 1.02rem; }
    .filters { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .drive-player { display: none; margin-bottom: 14px; background: #000; border: 1px solid var(--blue); border-radius: 10px; overflow: hidden; }
    .drive-player-head { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; padding: 10px 14px; background: var(--card); border-bottom: 1px solid var(--border); font-size: 0.88rem; }
    .drive-player video { width: 100%; max-height: 480px; background: #000; }
    .rec-list { background: var(--card); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
    .rec-item { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; padding: 10px 14px; border-bottom: 1px solid var(--border); font-size: 0.85rem; }
    .rec-item:last-child { border-bottom: none; }
    .rec-item.active { background: rgba(88,166,255,0.1); }
    .rec-meta { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
    .tag { font-size: 0.74rem; padding: 2px 8px; border-radius: 6px; background: #21262d; border: 1px solid var(--border); color: var(--blue); }
    .rec-actions { display: flex; flex-wrap: wrap; gap: 6px; }
    @media (max-width: 600px) { .grid { grid-template-columns: 1fr; } }
  </style>
</head>
<body>
  <header>
    <h1>📹 DVR Virtual (Docker Local)</h1>
    <div class="controls">
      <span class="pill" id="localInfo">Local: -- MB</span>
      <span class="pill" id="driveInfo" style="cursor:pointer;" onclick="openDriveModal()" title="Clique para gerenciar conexão com Google Drive"><span class="dot warn"></span>Drive: verificando...</span>
      <button class="btn" id="driveConnectBtn" onclick="openDriveModal()" title="Conectar ou Reconectar conta Google Drive">☁️ Drive</button>
      <button class="btn" id="qrHeaderBtn" onclick="openShareModal('all')" title="Gerar QR Code para visualizar no celular em outra rede (4G/5G)"><span class="dot warn" id="tunnelDot"></span>📱 QR / Celular</button>
      <span class="pill" id="clock">--:--:--</span>
      <div class="seg-group" title="Aplicar modo de gravação em todas as câmeras">
        <button class="seg-btn" onclick="setAllRecordMode('off')">Todas: Off</button>
        <button class="seg-btn" onclick="setAllRecordMode('motion')">🏃 Mov.</button>
        <button class="seg-btn" onclick="setAllRecordMode('continuous')">⏺ 24h</button>
      </div>
      <button class="btn" onclick="toggleLogs()">📋 Logs</button>
      <button class="btn" onclick="reloadAllPlayers()">↻ Recarregar</button>
    </div>
  </header>

  <main>
    <div id="driveBannerErr" style="display:none; margin-bottom:14px; padding:12px 16px; border-radius:10px; background:rgba(248,81,73,0.14); border:1px solid var(--red); align-items:center; justify-content:space-between; gap:12px; flex-wrap:wrap;">
      <span id="driveBannerText" style="color:#ff9b95; font-size:0.88rem;">⚠️ Atenção: falha na conexão com o Google Drive!</span>
      <button class="btn danger" onclick="openDriveModal()">🔗 Reconectar Google Drive Agora</button>
    </div>

    <div id="driveModal" style="display:none; margin-bottom:16px; padding:16px; background:var(--card); border:1px solid var(--blue); border-radius:10px;">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; gap:8px; flex-wrap:wrap;">
        <strong>☁️ Conexão com Google Drive (rclone)</strong>
        <button class="btn" onclick="closeDriveModal()">✕ Fechar</button>
      </div>
      <div id="driveModalStatus" style="font-size:0.86rem; color:var(--muted); margin-bottom:12px;">Verificando...</div>
      <div style="display:flex; flex-wrap:wrap; gap:8px; align-items:center;">
        <button class="btn primary" id="btnStartOAuth" onclick="startDriveConnect()">🔗 Conectar / Reconectar Conta Google</button>
        <button class="btn" onclick="testDriveNow()">🔎 Testar Conexão Agora</button>
        <a id="driveOAuthLink" href="#" target="_blank" class="btn" style="display:none; background:#238636; border-color:#2ea043; color:#fff; font-weight:600;">🚀 Abrir Login do Google (Permitir)</a>
      </div>
    </div>

    <div id="shareModal" style="display:none; margin-bottom:16px; padding:16px; background:var(--card); border:1px solid var(--blue); border-radius:10px;">
      <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; gap:8px; flex-wrap:wrap;">
        <strong>📱 Acesso Remoto no Celular &amp; QR Code (4G / 5G / Outra Rede)</strong>
        <div style="display:flex; gap:8px; align-items:center;">
          <button class="btn sm" id="btnToggleTunnel" onclick="toggleTunnel()">🌐 Desligar Túnel</button>
          <button class="btn sm" onclick="closeShareModal()">✕ Fechar</button>
        </div>
      </div>
      <div id="tunnelStatusBox" style="font-size:0.84rem; color:var(--muted); margin-bottom:12px;">Verificando Cloudflare Tunnel...</div>
      <div style="display:flex; flex-wrap:wrap; gap:18px; align-items:flex-start;">
        <div style="flex:1; min-width:260px;">
          <div style="display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin-bottom:10px;">
            <select id="shareScope" class="btn"></select>
            <select id="shareTtl" class="btn">
              <option value="0">Sem expiração</option>
              <option value="1">Expira em 1 hora</option>
              <option value="24" selected>Expira em 24 horas</option>
              <option value="168">Expira em 7 dias</option>
            </select>
            <label style="display:inline-flex; align-items:center; gap:5px; font-size:0.82rem; color:var(--text); cursor:pointer;">
              <input type="checkbox" id="shareAllowPtz" /> Permitir PTZ 360°
            </label>
            <button class="btn primary" onclick="createShareLink()">✨ Gerar QR Code</button>
          </div>
          <div style="font-size:0.78rem; color:var(--muted); margin-bottom:8px;">Links ativos (somente visualização — sem acesso a configurações, Drive ou excluir vídeos):</div>
          <div id="sharesList" style="display:flex; flex-direction:column; gap:6px; max-height:220px; overflow:auto;"></div>
        </div>
        <div id="qrPreviewBox" style="display:none; background:#fff; color:#0d1117; border-radius:12px; padding:14px; text-align:center; width:240px; flex-shrink:0;">
          <div id="qrPreviewTitle" style="font-weight:700; font-size:0.86rem; margin-bottom:6px; color:#0d1117;"></div>
          <img id="qrPreviewImg" src="" alt="QR Code" style="width:196px; height:196px; display:block; margin:0 auto;" />
          <div id="qrPreviewMeta" style="font-size:0.72rem; color:#444; margin:6px 0 8px;"></div>
          <div style="display:flex; gap:6px; justify-content:center; flex-wrap:wrap;">
            <button class="btn sm primary" style="background:#0d1117; color:#58a6ff;" onclick="copyActiveShareUrl()">📋 Copiar Link</button>
            <a id="qrPreviewOpen" href="#" target="_blank" class="btn sm" style="background:#21262d; color:#e6edf3;">🔗 Abrir</a>
          </div>
        </div>
      </div>
    </div>

    <div id="logsPanel" style="display:none; margin-bottom:16px; background:#0b0f14; border:1px solid var(--border); border-radius:10px; overflow:hidden;">
      <div style="display:flex; justify-content:space-between; align-items:center; padding:8px 14px; background:var(--card); border-bottom:1px solid var(--border); gap:8px; flex-wrap:wrap;">
        <div style="display:flex; gap:6px; align-items:center;">
          <strong>📋 Logs do Sistema</strong>
          <button class="btn" id="tabLogDvr" onclick="loadLogs('dvr')">DVR / FFmpeg / Drive</button>
          <button class="btn" id="tabLogGo2rtc" onclick="loadLogs('go2rtc')">go2rtc (ICSee)</button>
        </div>
        <div style="display:flex; gap:6px;">
          <button class="btn" onclick="loadLogs(currentLogSource)">↻ Atualizar</button>
          <button class="btn" onclick="toggleLogs()">✕ Fechar</button>
        </div>
      </div>
      <pre id="logsContent" style="padding:12px 14px; max-height:300px; overflow:auto; font-size:0.78rem; line-height:1.45; color:#c9d1d9; white-space:pre-wrap; word-break:break-word;">Carregando logs...</pre>
    </div>
    <div class="grid" id="camGrid"></div>

    <div class="section-head">
      <h2>💾 Gravações Recentes (Google Drive + Buffer Local)</h2>
      <div class="filters">
        <select id="filterCam" class="btn" onchange="renderRecordings()"><option value="">Todas as câmeras</option></select>
        <select id="filterDay" class="btn" onchange="renderRecordings()"><option value="">Todas as datas</option></select>
        <select id="filterKind" class="btn" onchange="renderRecordings()">
          <option value="">Todos os tipos</option>
          <option value="motion">🏃 Só Movimento</option>
          <option value="continuous">⏺ Contínuo 24h</option>
        </select>
        <span id="recStatus" style="font-size:0.8rem; color:var(--muted);"></span>
        <button class="btn" onclick="loadRecordings(true)">↻ Atualizar</button>
      </div>
    </div>

    <div class="drive-player" id="drivePlayerBox">
      <div class="drive-player-head">
        <span id="drivePlayerTitle">Reproduzindo gravação...</span>
        <div style="display:flex; gap:8px;">
          <a id="drivePlayerDl" class="btn" href="#" download>⬇ Baixar HD Original</a>
          <button class="btn" onclick="closeDrivePlayer()">✕ Fechar</button>
        </div>
      </div>
      <video id="driveVideo" controls playsinline></video>
    </div>

    <div class="rec-list" id="recList">
      <div class="rec-item" style="color:var(--muted)">Carregando gravações...</div>
    </div>
  </main>

  <script>
    const players = {};
    const camPausedMap = {};
    const camStateMap = {};
    const lastStreamGen = {};
    const retryTimers = {};
    const lastTimeCheck = {};
    let camerasMeta = [];
    let camNameMap = {};
    let allRecordings = [];
    let activeRelPath = "";
    let currentLogSource = "dvr";

    let driveAuthPoll = null;
    let activeShareUrl = "";
    let activeShareToken = "";
    let sharesMap = {};
    let lastTunnelState = { enabled: true, status: "starting", public_url: "" };

    function populateShareScopeSelect(selectedScope) {
      const sel = document.getElementById("shareScope");
      if (!sel) return;
      const prev = selectedScope || sel.value || "all";
      sel.innerHTML = `<option value="all">📹 Todas as câmeras</option>` +
        camerasMeta.map(c => `<option value="${c.id}">📷 ${c.name}</option>`).join("");
      sel.value = prev;
    }

    async function openShareModal(scope = "all") {
      populateShareScopeSelect(scope);
      const modal = document.getElementById("shareModal");
      modal.style.display = "block";
      modal.scrollIntoView({ behavior: "smooth", block: "nearest" });
      const data = await loadShares();
      if (data && data.shares) {
        const match = data.shares.find(s => !s.expired && s.scope === scope);
        if (match) {
          showQrPreview(match);
        } else if (scope !== "all" && data.tunnel && data.tunnel.status === "online") {
          document.getElementById("qrPreviewBox").style.display = "none";
        }
      }
    }

    function closeShareModal() {
      document.getElementById("shareModal").style.display = "none";
    }

    function updateTunnelUi(t) {
      if (!t) return;
      lastTunnelState = t;
      const dot = document.getElementById("tunnelDot");
      const btn = document.getElementById("btnToggleTunnel");
      const box = document.getElementById("tunnelStatusBox");
      if (dot) {
        dot.className = "dot " + (t.status === "online" ? "ok" : t.status === "error" ? "err" : "warn");
      }
      if (btn) {
        btn.textContent = t.enabled ? "🌐 Desligar Túnel" : "🌐 Ligar Túnel Externo";
        btn.className = t.enabled ? "btn sm danger" : "btn sm rec-off";
      }
      if (box) {
        if (!t.enabled) {
          box.innerHTML = `⚪ Túnel externo desligado. Ligue acima para gerar QR Codes acessíveis pelo 4G/5G.`;
        } else if (t.status === "online" && t.public_url) {
          box.innerHTML = `🟢 Túnel Cloudflare ativo: <code style="color:var(--green)">${t.public_url}</code> — escaneie o QR Code no celular (qualquer rede/4G/5G).`;
        } else if (t.status === "error") {
          box.innerHTML = `🔴 Erro no túnel Cloudflare: ${t.last_error || "tentando reconectar..."}`;
        } else {
          box.innerHTML = `🟡 Conectando túnel Cloudflare (aguarde ~5 segundos)...`;
        }
      }
    }

    async function toggleTunnel() {
      const next = !lastTunnelState.enabled;
      await fetch("/api/tunnel/toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: next }),
      });
      setTimeout(loadShares, 1500);
      fetchStatus();
    }

    function showQrPreview(item) {
      const box = document.getElementById("qrPreviewBox");
      const url = item.public_url || item.local_url;
      activeShareUrl = url;
      activeShareToken = item.token;
      document.getElementById("qrPreviewTitle").textContent = item.label + (item.allow_ptz ? " (PTZ)" : "");
      document.getElementById("qrPreviewImg").src = item.qr_svg_url + "?t=" + Date.now();
      document.getElementById("qrPreviewMeta").textContent = (item.public_url ? "🌐 Acesso Internet (4G/5G)" : "🏠 Apenas rede local") + " • " + item.expires_label;
      document.getElementById("qrPreviewOpen").href = url;
      box.style.display = "block";
    }

    async function copyActiveShareUrl() {
      if (!activeShareUrl) return;
      try {
        await navigator.clipboard.writeText(activeShareUrl);
        alert("Link copiado! Pode colar no WhatsApp:\n" + activeShareUrl);
      } catch (e) {
        prompt("Copie o link abaixo:", activeShareUrl);
      }
    }

    function showQrPreviewByToken(token) {
      if (sharesMap[token]) showQrPreview(sharesMap[token]);
    }

    async function copyShareUrlByToken(token) {
      const it = sharesMap[token];
      if (!it) return;
      const url = it.public_url || it.local_url;
      try { await navigator.clipboard.writeText(url); } catch (e) { prompt("Copie o link:", url); }
    }

    async function loadShares() {
      try {
        const res = await fetch("/api/shares");
        const data = await res.json();
        updateTunnelUi(data.tunnel);
        sharesMap = {};
        const list = document.getElementById("sharesList");
        if (!data.shares || !data.shares.length) {
          list.innerHTML = `<div style="font-size:0.8rem; color:var(--muted); padding:8px; border:1px dashed var(--border); border-radius:8px;">Nenhum link criado ainda. Escolha a câmera acima e clique em <b>✨ Gerar QR Code</b>.</div>`;
          return data;
        }
        data.shares.forEach(it => { sharesMap[it.token] = it; });
        list.innerHTML = data.shares.map(it => {
          const ptzBadge = it.allow_ptz ? `<span class="tag mov">PTZ</span>` : `<span class="tag" style="color:var(--muted)">Só ver</span>`;
          return `
            <div style="display:flex; justify-content:space-between; align-items:center; gap:8px; padding:7px 10px; background:#0d1117; border:1px solid ${it.token === activeShareToken ? 'var(--blue)' : 'var(--border)'}; border-radius:8px; font-size:0.8rem; flex-wrap:wrap;">
              <div style="display:flex; align-items:center; gap:6px; flex-wrap:wrap;">
                <strong>${it.label}</strong>
                ${ptzBadge}
                <span style="color:var(--muted)">${it.expires_label}</span>
              </div>
              <div style="display:flex; gap:5px;">
                <button class="btn sm primary" onclick="showQrPreviewByToken('${it.token}')">📱 Ver QR</button>
                <button class="btn sm" onclick="copyShareUrlByToken('${it.token}')">📋</button>
                <button class="btn sm danger" onclick="revokeShareLink('${it.token}')">🗑 Revogar</button>
              </div>
            </div>`;
        }).join("");
        if (activeShareToken) {
          const cur = data.shares.find(s => s.token === activeShareToken);
          if (cur) showQrPreview(cur);
        }
        return data;
      } catch (e) { return null; }
    }

    async function createShareLink() {
      const scope = document.getElementById("shareScope").value || "all";
      const ttl_hours = parseFloat(document.getElementById("shareTtl").value || "0");
      const allow_ptz = document.getElementById("shareAllowPtz").checked;
      try {
        const res = await fetch("/api/shares", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ scope, ttl_hours, allow_ptz }),
        });
        const data = await res.json();
        if (data.ok && data.share) {
          showQrPreview(data.share);
          loadShares();
        }
      } catch (e) {}
    }

    async function revokeShareLink(token) {
      if (!confirm("Revogar este link? Quem tiver o QR Code perderá o acesso imediatamente.")) return;
      await fetch("/api/shares/" + token, { method: "DELETE" });
      if (activeShareToken === token) {
        activeShareToken = "";
        activeShareUrl = "";
        document.getElementById("qrPreviewBox").style.display = "none";
      }
      loadShares();
    }

    function openDriveModal() {
      document.getElementById("driveModal").style.display = "block";
      fetchStatus();
    }

    function closeDriveModal() {
      document.getElementById("driveModal").style.display = "none";
      if (driveAuthPoll) { clearInterval(driveAuthPoll); driveAuthPoll = null; }
    }

    async function testDriveNow() {
      const box = document.getElementById("driveModalStatus");
      box.textContent = "⏳ Testando conexão real com o Google Drive...";
      try {
        const res = await fetch("/api/drive/check", { method: "POST" });
        const d = await res.json();
        box.textContent = d.ok ? "✅ Google Drive online e respondendo normalmente!" : ("🔴 Falha na conexão: " + (d.error || "erro desconhecido"));
        fetchStatus();
      } catch (e) { box.textContent = "❌ Erro ao testar."; }
    }

    async function startDriveConnect() {
      const box = document.getElementById("driveModalStatus");
      const linkEl = document.getElementById("driveOAuthLink");
      const btn = document.getElementById("btnStartOAuth");
      btn.disabled = true;
      linkEl.style.display = "none";
      box.textContent = "⏳ Iniciando rclone OAuth dentro do container...";
      try {
        const res = await fetch("/api/drive/connect", { method: "POST" });
        const d = await res.json();
        if (d.ok && d.url) {
          linkEl.href = d.url;
          linkEl.style.display = "inline-flex";
          box.innerHTML = `✅ Link gerado! Clique no botão verde <b>Abrir Login do Google</b> ao lado, faça login e clique em <b>Permitir</b> (o status atualizará sozinho).`;
          window.open(d.url, "_blank");
          if (driveAuthPoll) clearInterval(driveAuthPoll);
          driveAuthPoll = setInterval(async () => {
            const stRes = await fetch("/api/drive/connect_status");
            const st = await stRes.json();
            if (st.message) box.textContent = st.message;
            if (!st.running) {
              clearInterval(driveAuthPoll);
              driveAuthPoll = null;
              btn.disabled = false;
              linkEl.style.display = "none";
              fetchStatus();
            }
          }, 2000);
        } else {
          box.textContent = "❌ Não foi possível gerar o link: " + (d.message || "erro");
          btn.disabled = false;
        }
      } catch (e) {
        box.textContent = "❌ Erro ao iniciar conexão OAuth.";
        btn.disabled = false;
      }
    }

    function toggleLogs() {
      const p = document.getElementById("logsPanel");
      const show = (p.style.display === "none");
      p.style.display = show ? "block" : "none";
      if (show) loadLogs(currentLogSource);
    }

    async function loadLogs(src) {
      currentLogSource = src || "dvr";
      const box = document.getElementById("logsContent");
      document.getElementById("tabLogDvr").className = "btn" + (currentLogSource === "dvr" ? " primary" : "");
      document.getElementById("tabLogGo2rtc").className = "btn" + (currentLogSource === "go2rtc" ? " primary" : "");
      try {
        const res = await fetch(`/api/logs?source=${currentLogSource}&lines=150`);
        const data = await res.json();
        box.textContent = data.text || "(sem logs ainda)";
        box.scrollTop = box.scrollHeight;
      } catch (e) {
        box.textContent = "Erro ao carregar logs.";
      }
    }

    function stopPlayer(camId) {
      if (retryTimers[camId]) { clearTimeout(retryTimers[camId]); delete retryTimers[camId]; }
      delete lastTimeCheck[camId];
      if (players[camId]) { try { players[camId].destroy(); } catch (e) {} delete players[camId]; }
      const v = document.getElementById("vid-" + camId);
      if (v) { v.pause(); v.removeAttribute("src"); v.load(); }
    }

    function scheduleReload(camId, delayMs = 2500) {
      if (camPausedMap[camId] || retryTimers[camId]) return;
      retryTimers[camId] = setTimeout(() => {
        delete retryTimers[camId];
        initPlayer(camId);
      }, delayMs);
    }

    function initPlayer(camId) {
      if (camPausedMap[camId]) { stopPlayer(camId); return; }
      const video = document.getElementById("vid-" + camId);
      if (!video) return;
      if (retryTimers[camId]) { clearTimeout(retryTimers[camId]); delete retryTimers[camId]; }
      if (players[camId]) { try { players[camId].destroy(); } catch (e) {} delete players[camId]; }
      lastTimeCheck[camId] = { t: -1, stuck: 0 };
      const src = "/hls/" + camId + "/index.m3u8?t=" + Date.now();
      if (Hls.isSupported()) {
        const hls = new Hls({
          liveSyncDurationCount: 3,
          liveMaxLatencyDurationCount: 8,
          maxBufferLength: 16,
          fragLoadingMaxRetry: 6,
          manifestLoadingMaxRetry: 6,
          enableWorker: true,
          lowLatencyMode: true,
        });
        hls.loadSource(src);
        hls.attachMedia(video);
        hls.on(Hls.Events.MANIFEST_PARSED, () => video.play().catch(() => {}));
        hls.on(Hls.Events.ERROR, (ev, data) => {
          if (!data.fatal || camPausedMap[camId]) return;
          if (data.type === Hls.ErrorTypes.MEDIA_ERROR) {
            try { hls.recoverMediaError(); return; } catch (e) {}
          }
          scheduleReload(camId, 2500);
        });
        players[camId] = hls;
      } else if (video.canPlayType("application/vnd.apple.mpegurl")) {
        video.onerror = () => scheduleReload(camId, 2500);
        video.onended = () => scheduleReload(camId, 1500);
        video.src = src;
        video.play().catch(() => {});
      }
    }

    function toggleDesktopMute(camId) {
      const v = document.getElementById("vid-" + camId);
      const b = document.getElementById("dmute-" + camId);
      if (!v) return;
      v.muted = !v.muted;
      if (!v.muted) v.play().catch(() => {});
      if (b) b.textContent = v.muted ? "🔇" : "🔊";
    }

    function checkLiveHealth() {
      if (document.hidden) return;
      camerasMeta.forEach(c => {
        const cid = c.id;
        if (camPausedMap[cid] || camStateMap[cid] !== "online") return;
        const v = document.getElementById("vid-" + cid);
        if (!v) return;
        const hls = players[cid];
        // Se ficou atrasado >15s da ponta ao vivo, salta de volta para o ao vivo
        if (hls && typeof hls.liveSyncPosition === "number" && hls.liveSyncPosition > 0 && v.currentTime > 0 && (hls.liveSyncPosition - v.currentTime) > 15) {
          try { v.currentTime = hls.liveSyncPosition; v.play().catch(() => {}); } catch (e) {}
          lastTimeCheck[cid] = { t: v.currentTime, stuck: 0 };
          return;
        }
        const prev = lastTimeCheck[cid] || { t: -1, stuck: 0 };
        if (v.ended || v.readyState < 2 || v.currentTime === prev.t) {
          prev.stuck += 1;
          if (prev.stuck >= 2) {
            prev.stuck = 0;
            initPlayer(cid);
          }
        } else {
          prev.t = v.currentTime;
          prev.stuck = 0;
          if (v.paused) v.play().catch(() => {});
        }
        lastTimeCheck[cid] = prev;
      });
    }

    document.addEventListener("visibilitychange", () => {
      if (document.hidden) return;
      camerasMeta.forEach(c => {
        const cid = c.id;
        if (camPausedMap[cid] || camStateMap[cid] !== "online") return;
        const v = document.getElementById("vid-" + cid);
        const hls = players[cid];
        if (v && hls && typeof hls.liveSyncPosition === "number" && hls.liveSyncPosition > 0) {
          try { v.currentTime = hls.liveSyncPosition; v.play().catch(() => {}); } catch (e) { initPlayer(cid); }
        } else if (v && (v.ended || v.readyState < 2)) {
          initPlayer(cid);
        }
      });
    });

    setInterval(checkLiveHealth, 5000);

    function reloadAllPlayers() { camerasMeta.forEach(c => { if (!camPausedMap[c.id]) initPlayer(c.id); }); }

    function toggleFullscreen(camId) {
      const v = document.getElementById("vid-" + camId);
      if (v && v.requestFullscreen) v.requestFullscreen();
    }

    async function ptzMove(camId, dir) {
      const msg = document.getElementById("ptz-" + camId);
      if (msg) msg.textContent = "Movendo (" + dir + ")...";
      try {
        const res = await fetch(`/api/ptz/${camId}/${dir}`, { method: "POST" });
        const data = await res.json();
        if (msg) msg.textContent = data.ok ? ("✅ " + data.msg) : ("⚠️ " + data.msg);
      } catch (e) { if (msg) msg.textContent = "⚠️ Erro PTZ"; }
    }

    async function setCamSetting(camId, payload) {
      try {
        await fetch(`/api/camera/${camId}/settings`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (payload.paused === true) {
          camPausedMap[camId] = true;
          stopPlayer(camId);
        } else if (payload.paused === false) {
          camPausedMap[camId] = false;
          setTimeout(() => initPlayer(camId), 3500);
        } else if (payload.record_mode !== undefined && !camPausedMap[camId]) {
          setTimeout(() => initPlayer(camId), 3500);
        }
        fetchStatus();
      } catch (e) {}
    }

    async function setAllRecordMode(mode) {
      try {
        await fetch("/api/cameras/record_mode", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ record_mode: mode }),
        });
        setTimeout(() => reloadAllPlayers(), 4000);
        fetchStatus();
      } catch (e) {}
    }

    function updateCamCardControls(cam) {
      const wasPaused = !!camPausedMap[cam.id];
      const prevGen = lastStreamGen[cam.id];
      camPausedMap[cam.id] = !!cam.paused;
      camStateMap[cam.id] = cam.state;
      if (cam.paused && !wasPaused) stopPlayer(cam.id);

      // Se o backend reiniciou o FFmpeg e a câmera voltou online com novo stream_gen, ressincroniza o HLS automaticamente!
      if (!cam.paused && cam.state === "online" && cam.stream_gen > 0) {
        if (prevGen !== undefined && cam.stream_gen !== prevGen) {
          lastStreamGen[cam.id] = cam.stream_gen;
          initPlayer(cam.id);
        } else if (prevGen === undefined) {
          lastStreamGen[cam.id] = cam.stream_gen;
        }
      }

      const b = document.getElementById("badge-" + cam.id);
      if (b) { b.textContent = cam.state; b.className = "badge " + cam.state; }

      const mb = document.getElementById("motbadge-" + cam.id);
      if (mb) {
        if (cam.motion_recording) {
          mb.style.display = "inline-block";
          mb.className = cam.motion_detected ? "badge motion" : "badge mrec";
          mb.textContent = cam.motion_detected ? `🏃 MOVIMENTO (${cam.motion_pct}%)` : "⏺ GRAV. MOV";
        } else if (cam.motion_detected) {
          mb.style.display = "inline-block";
          mb.className = "badge motion";
          mb.textContent = `🏃 MOVIMENTO (${cam.motion_pct}%)`;
        } else {
          mb.style.display = "none";
        }
      }

      const ov = document.getElementById("paused-ov-" + cam.id);
      if (ov) ov.style.display = cam.paused ? "flex" : "none";

      ["off", "motion", "continuous"].forEach(m => {
        const el = document.getElementById(`rec-${cam.id}-${m}`);
        if (el) el.className = "seg-btn" + (cam.record_mode === m ? ` active-${m}` : "");
      });

      const sens = document.getElementById("sens-" + cam.id);
      if (sens) {
        sens.style.display = (cam.record_mode === "motion") ? "inline-block" : "none";
        if (sens.value !== cam.motion_sensitivity) sens.value = cam.motion_sensitivity;
      }

      const pbtn = document.getElementById("pausebtn-" + cam.id);
      if (pbtn) {
        if (cam.paused) {
          pbtn.textContent = "▶ Conectar";
          pbtn.className = "btn sm rec-off";
          pbtn.onclick = () => setCamSetting(cam.id, { paused: false });
        } else {
          pbtn.textContent = "⏸ Pausar";
          pbtn.className = "btn sm danger";
          pbtn.onclick = () => setCamSetting(cam.id, { paused: true });
        }
      }

      const m = document.getElementById("meta-" + cam.id);
      if (m) {
        if (cam.paused) {
          m.textContent = "Reconexões interrompidas pelo usuário";
        } else {
          const motInfo = cam.record_mode === "motion" ? ` | Mov: ${cam.motion_pct}% (${cam.motion_events} ev.)` : "";
          m.textContent = `Reconexões: ${cam.restarts}${motInfo}` + (cam.last_error ? ` | ${cam.last_error}` : "");
        }
      }
    }

    async function fetchStatus() {
      try {
        const res = await fetch("/api/status");
        const data = await res.json();
        const st = data.state;

        const locEl = document.getElementById("localInfo");
        const locPrefix = data.delete_after_upload ? "Buffer SSD" : "Local";
        locEl.textContent = `${locPrefix}: ${st.local_used_mb} MB / ${data.local_limit_gb} GB (${st.total_local_files} arq.)`;
        locEl.title = data.delete_after_upload
          ? "Modo Enviar-e-Apagar ativo: vídeos são removidos do SSD assim que sobem para o Google Drive."
          : "Espaço usado no disco local.";

        if (data.tunnel) updateTunnelUi(data.tunnel);

        const dEl = document.getElementById("driveInfo");
        const banner = document.getElementById("driveBannerErr");
        const bannerTxt = document.getElementById("driveBannerText");
        const modalSt = document.getElementById("driveModalStatus");
        const pend = st.drive_pending > 0 ? ` • ${st.drive_pending} fila` : "";
        const lastOk = st.drive_last_ok ? ` • último OK ${st.drive_last_ok}` : "";

        if (st.drive_status === "ok") {
          dEl.className = "pill ok";
          dEl.title = `Google Drive conectado${lastOk}. Clique para gerenciar.`;
          dEl.innerHTML = `<span class="dot ok"></span>Drive OK • ${st.drive_used_mb} MB / ${data.drive_limit_gb} GB (${st.drive_uploaded} env.${pend})`;
          banner.style.display = "none";
          if (!driveAuthPoll && modalSt) modalSt.textContent = `🟢 Conectado! Uso: ${st.drive_used_mb} MB / ${data.drive_limit_gb} GB (${st.drive_uploaded} enviados nesta sessão${lastOk}).`;
        } else if (st.drive_status === "syncing") {
          dEl.className = "pill sync";
          dEl.title = "Enviando gravações para o Google Drive...";
          dEl.innerHTML = `<span class="dot sync"></span>Drive: enviando... (${st.drive_used_mb} MB${pend})`;
          banner.style.display = "none";
          if (!driveAuthPoll && modalSt) modalSt.textContent = `🔄 Sincronizando gravações com o Google Drive (${st.drive_pending} na fila)...`;
        } else if (st.drive_status === "error") {
          dEl.className = "pill err";
          dEl.title = "ERRO Google Drive: " + (st.drive_last_error || "falha de conexão");
          dEl.innerHTML = `<span class="dot err"></span>Drive: ERRO (clique!)`;
          banner.style.display = "flex";
          bannerTxt.textContent = `🔴 Google Drive desconectado/erro — gravações paradas de subir! Motivo: ${st.drive_last_error || "falha de autenticação ou rede"}`;
          if (!driveAuthPoll && modalSt) modalSt.textContent = `🔴 Erro atual: ${st.drive_last_error || "falha na conexão"}`;
        } else {
          dEl.className = "pill warn";
          dEl.title = "Google Drive ainda não conectado. Clique para conectar.";
          dEl.innerHTML = `<span class="dot warn"></span>Drive: não conectado (clique!)`;
          banner.style.display = "none";
          if (!driveAuthPoll && modalSt) modalSt.textContent = "🟡 Nenhuma conta Google Drive conectada. Clique em 'Conectar / Reconectar Conta Google' abaixo.";
        }

        if (camerasMeta.length === 0) {
          camerasMeta = data.cameras;
          camerasMeta.forEach(c => { camNameMap[c.id] = c.name; camPausedMap[c.id] = !!c.paused; });
          const grid = document.getElementById("camGrid");
          grid.innerHTML = "";
          camerasMeta.forEach(cam => {
            const card = document.createElement("div");
            card.className = "cam-card";
            card.innerHTML = `
              <div class="cam-header">
                <strong>${cam.name}</strong>
                <div class="cam-badges">
                  <span class="badge motion" id="motbadge-${cam.id}" style="display:none;">🏃 MOVIMENTO</span>
                  <span class="badge ${cam.state}" id="badge-${cam.id}">${cam.state}</span>
                </div>
              </div>
              <div class="video-wrap">
                <video id="vid-${cam.id}" controls muted playsinline autoplay></video>
                <div class="paused-overlay" id="paused-ov-${cam.id}">
                  <div style="font-size:1.5rem;">⏸️</div>
                  <div>Conexão pausada (reconexões interrompidas)</div>
                  <button class="btn rec-off" onclick="setCamSetting('${cam.id}', { paused: false })">▶ Conectar Câmera</button>
                </div>
              </div>
              <div class="cam-ctrl-bar">
                <div style="display:flex; align-items:center; gap:6px; flex-wrap:wrap;">
                  <div class="seg-group" title="Modo de gravação individual desta câmera">
                    <button class="seg-btn" id="rec-${cam.id}-off" onclick="setCamSetting('${cam.id}', { record_mode: 'off' })">⏹ Off</button>
                    <button class="seg-btn" id="rec-${cam.id}-motion" onclick="setCamSetting('${cam.id}', { record_mode: 'motion' })">🏃 Mov.</button>
                    <button class="seg-btn" id="rec-${cam.id}-continuous" onclick="setCamSetting('${cam.id}', { record_mode: 'continuous' })">⏺ 24h</button>
                  </div>
                  <select class="mini-sel" id="sens-${cam.id}" title="Sensibilidade da detecção de movimento" onchange="setCamSetting('${cam.id}', { motion_sensitivity: this.value })">
                    <option value="low">Sens: Baixa</option>
                    <option value="medium">Sens: Média</option>
                    <option value="high">Sens: Alta</option>
                  </select>
                </div>
                <button class="btn sm danger" id="pausebtn-${cam.id}">⏸ Pausar</button>
              </div>
              ${cam.has_ptz ? `
              <div class="ptz-bar">
                <div class="ptz-pad">
                  <button class="ptz-btn" title="Esquerda" onclick="ptzMove('${cam.id}', 'left')">⬅</button>
                  <button class="ptz-btn" title="Cima" onclick="ptzMove('${cam.id}', 'up')">⬆</button>
                  <button class="ptz-btn" title="Parar" onclick="ptzMove('${cam.id}', 'stop')">⏹</button>
                  <button class="ptz-btn" title="Baixo" onclick="ptzMove('${cam.id}', 'down')">⬇</button>
                  <button class="ptz-btn" title="Direita" onclick="ptzMove('${cam.id}', 'right')">➡</button>
                </div>
                <span class="ptz-msg" id="ptz-${cam.id}">PTZ 360° pronto</span>
              </div>` : ``}
              <div class="cam-footer">
                <span id="meta-${cam.id}">Reconexões: ${cam.restarts}</span>
                <div>
                  <button class="btn sm" id="dmute-${cam.id}" title="Ativar/Desativar Som" onclick="toggleDesktopMute('${cam.id}')">🔇</button>
                  <button class="btn sm" title="Gerar QR Code só desta câmera para celular" onclick="openShareModal('${cam.id}')">📱 QR</button>
                  <button class="btn sm" onclick="initPlayer('${cam.id}')">↻</button>
                  <button class="btn sm" onclick="toggleFullscreen('${cam.id}')">⛶ Tela Cheia</button>
                </div>
              </div>`;
            grid.appendChild(card);
            updateCamCardControls(cam);
            if (!cam.paused) initPlayer(cam.id);
          });
        } else {
          data.cameras.forEach(cam => updateCamCardControls(cam));
        }
      } catch (e) {}
    }

    async function loadRecordings(force = false) {
      try {
        const res = await fetch(force ? "/api/recordings?refresh=1" : "/api/recordings");
        allRecordings = await res.json();
        const camSel = document.getElementById("filterCam");
        const daySel = document.getElementById("filterDay");
        const prevCam = camSel.value, prevDay = daySel.value;
        const cams = [...new Set(allRecordings.map(r => r.cam))].sort();
        const days = [...new Set(allRecordings.map(r => r.day))].sort().reverse();
        camSel.innerHTML = `<option value="">Todas as câmeras (${cams.length})</option>` + cams.map(c => `<option value="${c}">${camNameMap[c] || c}</option>`).join("");
        daySel.innerHTML = `<option value="">Todas as datas (${days.length})</option>` + days.map(d => `<option value="${d}">${d}</option>`).join("");
        if (cams.includes(prevCam)) camSel.value = prevCam;
        if (days.includes(prevDay)) daySel.value = prevDay;
        renderRecordings();
      } catch (e) {}
    }

    function renderRecordings() {
      const camF = document.getElementById("filterCam").value;
      const dayF = document.getElementById("filterDay").value;
      const kindF = document.getElementById("filterKind").value;
      const filtered = allRecordings.filter(r => (!camF || r.cam === camF) && (!dayF || r.day === dayF) && (!kindF || r.kind === kindF));
      const box = document.getElementById("recList");
      document.getElementById("recStatus").textContent = `${filtered.length} vídeo(s)`;
      if (!filtered.length) {
        box.innerHTML = `<div class="rec-item" style="color:var(--muted)">Nenhum vídeo salvo com esse filtro ainda.</div>`;
        return;
      }
      box.innerHTML = filtered.slice(0, 80).map(it => {
        const label = camNameMap[it.cam] || it.cam;
        const active = it.rel_path === activeRelPath ? " active" : "";
        const kindTag = it.kind === "motion"
          ? `<span class="tag mov">🏃 Movimento</span>`
          : `<span class="tag" style="color:var(--muted);">⏺ Contínuo</span>`;
        const srcTag = it.source === "drive"
          ? `<span class="tag" style="color:var(--green); border-color:rgba(63,185,80,0.35);" title="Salvo no Google Drive (0 MB no SSD)">☁️ Drive</span>`
          : `<span class="tag" style="color:var(--yellow); border-color:rgba(210,153,34,0.4);" title="No buffer local (aguardando upload)">💻 Local</span>`;
        return `
          <div class="rec-item${active}">
            <div class="rec-meta">
              <span class="tag">${label}</span>
              ${kindTag}
              ${srcTag}
              <b>${it.day} ${it.time_label}</b>
              <span style="color:var(--muted)">(${it.size_mb} MB)</span>
            </div>
            <div class="rec-actions">
              <button class="btn primary" onclick="playDriveClip('${it.rel_path}', '${label} — ${it.day} ${it.time_label}', '${it.source || "local"}')">▶ Assistir</button>
              <a class="btn" href="/recordings/${it.rel_path}?dl=1" download>⬇ Baixar HD</a>
              <button class="btn danger" onclick="deleteRecording('${it.rel_path}')">🗑</button>
            </div>
          </div>`;
      }).join("");
    }

    async function playDriveClip(relPath, title, source = "local") {
      const box = document.getElementById("drivePlayerBox");
      const titleEl = document.getElementById("drivePlayerTitle");
      const dlEl = document.getElementById("drivePlayerDl");
      const vid = document.getElementById("driveVideo");
      activeRelPath = relPath;
      renderRecordings();
      box.style.display = "block";
      titleEl.textContent = source === "drive"
        ? `☁️ Baixando do Google Drive e preparando vídeo (${title})...`
        : `⏳ Preparando vídeo (${title})...`;
      dlEl.href = "/recordings/" + relPath + "?dl=1";
      box.scrollIntoView({ behavior: "smooth", block: "nearest" });
      try {
        const res = await fetch("/api/prepare_recording/" + relPath, { method: "POST" });
        const data = await res.json();
        if (!data.ok) { titleEl.textContent = "❌ " + data.error; return; }
        titleEl.textContent = `🎬 ${title}`;
        vid.src = data.url + "?t=" + Date.now();
        vid.play().catch(() => {});
      } catch (e) { titleEl.textContent = "❌ Falha ao carregar vídeo."; }
    }

    function closeDrivePlayer() {
      const vid = document.getElementById("driveVideo");
      vid.pause(); vid.removeAttribute("src");
      document.getElementById("drivePlayerBox").style.display = "none";
      activeRelPath = ""; renderRecordings();
    }

    async function deleteRecording(relPath) {
      if (!confirm("Apagar gravação permanentemente (local e Google Drive)?\n" + relPath)) return;
      const res = await fetch("/api/recordings/" + relPath, { method: "DELETE" });
      const data = await res.json();
      if (data.ok) { if (activeRelPath === relPath) closeDrivePlayer(); loadRecordings(true); fetchStatus(); }
    }

    setInterval(() => { document.getElementById("clock").textContent = new Date().toLocaleTimeString("pt-BR"); }, 1000);
    fetchStatus(); loadRecordings();
    setInterval(fetchStatus, 5000); setInterval(loadRecordings, 30000);
  </script>
</body>
</html>"""


@app.route("/")
@require_auth
def index():
    return HTML_PAGE


@app.route("/hls/<cam_id>/<path:filename>")
@require_auth
def serve_hls(cam_id, filename):
    cam_dir = os.path.join(HLS_DIR, cam_id)
    if not os.path.isdir(cam_dir):
        abort(404)
    resp = send_from_directory(cam_dir, filename)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@app.route("/recordings/<path:rel_path>")
@require_auth
def serve_recording(rel_path):
    try:
        fp = _ensure_local_or_fetch(rel_path)
    except FileNotFoundError:
        abort(404)
    as_dl = request.args.get("dl") == "1"
    return send_file(fp, as_attachment=as_dl, download_name=os.path.basename(rel_path), conditional=True)


@app.route("/play_cache/<path:fname>")
@require_auth
def serve_play_cache(fname):
    return send_from_directory(PLAY_CACHE_DIR, fname)


@app.route("/api/prepare_recording/<path:rel_path>", methods=["POST"])
@require_auth
def api_prepare_recording(rel_path):
    try:
        src_fp = _ensure_local_or_fetch(rel_path)
    except FileNotFoundError as e:
        return jsonify({"ok": False, "error": str(e)}), 404
    if not os.path.isfile(src_fp):
        return jsonify({"ok": False, "error": "Arquivo não encontrado"}), 404
    try:
        codec = subprocess.check_output(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=codec_name", "-of", "default=nw=1:nk=1", src_fp],
            stderr=subprocess.DEVNULL, timeout=15,
        ).decode().strip().lower()
        if codec == "h264":
            if os.path.realpath(src_fp).startswith(os.path.realpath(PLAY_CACHE_DIR) + os.sep):
                return jsonify({"ok": True, "url": f"/play_cache/{os.path.basename(src_fp)}"})
            return jsonify({"ok": True, "url": f"/recordings/{rel_path}"})
        key = hashlib.md5(f"{rel_path}:{os.path.getsize(src_fp)}".encode()).hexdigest()[:16]
        out_name = f"web_{key}.mp4"
        out_fp = os.path.join(PLAY_CACHE_DIR, out_name)
        with _CONVERT_LOCK:
            if not os.path.exists(out_fp) or os.path.getsize(out_fp) < 10_000:
                subprocess.run(
                    ["ffmpeg", "-y", "-nostdin", "-v", "error", "-i", src_fp,
                     "-vf", "scale='min(960,iw)':-2",
                     "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26",
                     "-pix_fmt", "yuv420p", "-c:a", "copy", "-movflags", "+faststart", out_fp],
                    timeout=90, check=True,
                )
            prune_play_cache(keep_paths=(out_fp,))
        return jsonify({"ok": True, "url": f"/play_cache/{out_name}"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/recordings/<path:rel_path>", methods=["DELETE"])
@require_auth
def api_delete_recording(rel_path):
    fp = _safe_rec_path(rel_path)
    deleted_any = False
    if os.path.isfile(fp):
        try:
            os.remove(fp)
            deleted_any = True
        except OSError:
            pass
    if is_rclone_configured():
        remote_file = f"{RCLONE_REMOTE.rstrip('/')}/{rel_path}"
        res = subprocess.run(
            ["rclone", "--config", RCLONE_CONF, "deletefile", "--drive-use-trash=false", remote_file],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30,
        )
        if res.returncode == 0:
            deleted_any = True
    key = hashlib.md5(rel_path.encode("utf-8")).hexdigest()[:16]
    dl_fp = os.path.join(PLAY_CACHE_DIR, f"dl_{key}.mp4")
    if os.path.isfile(dl_fp):
        try:
            os.remove(dl_fp)
        except OSError:
            pass
    if not deleted_any:
        return jsonify({"ok": False, "error": "Arquivo não encontrado"}), 404
    enforce_local_limit()
    _invalidate_drive_list_cache()
    return jsonify({"ok": True})


@app.route("/api/drive/check", methods=["POST"])
@require_auth
def api_drive_check():
    ok = check_drive_health()
    if ok:
        threading.Thread(target=enforce_drive_limit, daemon=True).start()
    return jsonify({"ok": ok, "status": DVR_STATE["drive_status"], "error": DVR_STATE["drive_last_error"]})


@app.route("/api/drive/connect", methods=["POST"])
@require_auth
def api_drive_connect():
    res = start_drive_oauth_flow()
    return jsonify(res)


@app.route("/api/drive/connect_status")
@require_auth
def api_drive_connect_status():
    return jsonify({
        "running": _DRIVE_AUTH_STATE["running"],
        "url": _DRIVE_AUTH_STATE["url"],
        "message": _DRIVE_AUTH_STATE["message"],
        "drive_status": DVR_STATE["drive_status"],
    })


@app.route("/api/logs")
@require_auth
def api_logs():
    src = request.args.get("source", "dvr")
    lines_n = min(max(int(request.args.get("lines", "150")), 10), 500)
    fp = GO2RTC_LOG_FILE if src == "go2rtc" else DVR_LOG_FILE
    if not os.path.isfile(fp):
        return jsonify({"source": src, "text": "(arquivo de log ainda vazio)"})
    try:
        with open(fp, "r", encoding="utf-8", errors="ignore") as f:
            all_lines = f.readlines()
        tail = "".join(all_lines[-lines_n:])
        if CAMERA_PASSWORD:
            tail = tail.replace(CAMERA_PASSWORD, "***").replace(quote(CAMERA_PASSWORD, safe=""), "***")
        return jsonify({"source": src, "text": tail})
    except Exception as e:
        return jsonify({"source": src, "text": f"Erro ao ler log: {e}"})


@app.route("/api/status")
@require_auth
def api_status():
    cams_out = []
    for cam in CAMERAS:
        cid = cam["id"]
        st = DVR_STATUS.get(cid, {})
        cset = get_cam_setting(cid)
        cams_out.append({
            "id": cid,
            "name": cam["name"],
            "state": st.get("state", "desconhecido"),
            "restarts": st.get("restarts", 0),
            "stream_gen": st.get("stream_gen", 0),
            "last_error": st.get("last_error", ""),
            "recording": st.get("recording", False),
            "record_mode": cset["record_mode"],
            "paused": cset["paused"],
            "motion_sensitivity": cset["motion_sensitivity"],
            "motion_detected": st.get("motion_detected", False),
            "motion_recording": st.get("motion_recording", False),
            "motion_pct": st.get("motion_pct", 0.0),
            "motion_events": st.get("motion_events", 0),
            "has_ptz": cid in PTZ_CONTROLLERS,
        })
    return jsonify({
        "state": DVR_STATE,
        "tunnel": TUNNEL_STATE,
        "local_limit_gb": LOCAL_MAX_GB,
        "drive_limit_gb": DRIVE_MAX_GB,
        "delete_after_upload": DELETE_AFTER_UPLOAD,
        "cameras": cams_out,
    })


@app.route("/api/camera/<cam_id>/settings", methods=["POST"])
@require_auth
def api_camera_settings(cam_id):
    if not any(c["id"] == cam_id for c in CAMERAS):
        return jsonify({"ok": False, "error": "Câmera não encontrada"}), 404
    body = request.get_json(silent=True) or {}
    updated = update_cam_setting(cam_id, **body)
    return jsonify({"ok": True, "id": cam_id, "settings": updated})


@app.route("/api/cameras/record_mode", methods=["POST"])
@require_auth
def api_all_record_mode():
    body = request.get_json(silent=True) or {}
    mode = body.get("record_mode")
    if mode not in VALID_RECORD_MODES:
        return jsonify({"ok": False, "error": "Modo inválido"}), 400
    for cam in CAMERAS:
        update_cam_setting(cam["id"], record_mode=mode)
    DVR_STATE["recording_enabled"] = (mode != "off")
    return jsonify({"ok": True, "record_mode": mode})


@app.route("/api/ptz/<cam_id>/<direction>", methods=["POST"])
@require_auth
def api_ptz(cam_id, direction):
    ptz = PTZ_CONTROLLERS.get(cam_id)
    if not ptz:
        return jsonify({"ok": False, "msg": "PTZ não configurado"}), 404
    cam_cfg = next((c for c in CAMERAS if c["id"] == cam_id), {})
    vecs = {"left": (-0.5, 0.0), "right": (0.5, 0.0), "up": (0.0, 0.5), "down": (0.0, -0.5)}
    if direction == "stop":
        ok, msg = ptz.stop()
        return jsonify({"ok": ok, "msg": msg})
    if direction not in vecs:
        return jsonify({"ok": False, "msg": "Direção inválida"}), 400
    x, y = vecs[direction]
    if cam_cfg.get("invert_x"):
        x = -x
    if cam_cfg.get("invert_y"):
        y = -y
    ok, msg = ptz.move(x, y, duration=0.45)
    return jsonify({"ok": ok, "msg": msg})


@app.route("/api/toggle_recording", methods=["POST"])
@require_auth
def api_toggle_recording():
    DVR_STATE["recording_enabled"] = not DVR_STATE["recording_enabled"]
    return jsonify({"recording_enabled": DVR_STATE["recording_enabled"]})


@app.route("/api/recordings")
@require_auth
def api_recordings():
    force = request.args.get("refresh") == "1"
    by_rel = {}
    for it in fetch_drive_recordings(force=force):
        by_rel[it["rel_path"]] = it
    for root, _, files in os.walk(RECORDINGS_DIR):
        for fn in files:
            if fn.endswith(".mp4"):
                fp = os.path.join(root, fn)
                rel = os.path.relpath(fp, RECORDINGS_DIR).replace("\\", "/")
                parts = rel.split("/")
                cam = parts[0] if parts else "cam"
                day = parts[1] if len(parts) > 2 else fn[:10]
                m_time = re.search(r"_(\d{2})-(\d{2})-(\d{2})(?:_mov)?\.mp4$", fn)
                time_label = f"{m_time.group(1)}:{m_time.group(2)}:{m_time.group(3)}" if m_time else fn
                kind = "motion" if fn.endswith("_mov.mp4") else "continuous"
                try:
                    st = os.stat(fp)
                    by_rel[rel] = {
                        "mtime": st.st_mtime,
                        "cam": cam,
                        "day": day,
                        "time_label": time_label,
                        "kind": kind,
                        "source": "local",
                        "rel_path": rel,
                        "size_mb": round(st.st_size / (1024 * 1024), 2),
                    }
                except OSError:
                    pass
    items = sorted(by_rel.values(), key=lambda x: x["mtime"], reverse=True)
    return jsonify(items[:200])


SHARE_HTML_PAGE = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
  <title>DVR Ao Vivo</title>
  <script src="https://cdn.jsdelivr.net/npm/hls.js@1.5.13/dist/hls.min.js"></script>
  <style>
    :root { --bg: #0d1117; --card: #161b22; --border: #30363d; --text: #e6edf3; --muted: #8b949e; --green: #3fb950; --yellow: #d29922; --blue: #58a6ff; --red: #f85149; }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); min-height: 100vh; }
    header { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 12px 14px; background: var(--card); border-bottom: 1px solid var(--border); position: sticky; top: 0; z-index: 10; }
    header h1 { font-size: 1rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .btn { cursor: pointer; border: 1px solid var(--border); background: #21262d; color: var(--text); padding: 6px 10px; border-radius: 8px; font-size: 0.84rem; }
    .btn:active { background: var(--blue); color: #000; }
    main { padding: 12px; max-width: 1400px; margin: 0 auto; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(310px, 1fr)); gap: 14px; }
    .grid.single { grid-template-columns: 1fr; max-width: 960px; margin: 0 auto; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; overflow: hidden; }
    .card-head { display: flex; justify-content: space-between; align-items: center; padding: 10px 12px; border-bottom: 1px solid var(--border); font-size: 0.92rem; }
    .badge { font-size: 0.7rem; font-weight: 700; padding: 3px 8px; border-radius: 999px; text-transform: uppercase; }
    .badge.online { background: rgba(63,185,80,0.18); color: var(--green); }
    .badge.conectando, .badge.reconectando, .badge.iniciando { background: rgba(210,153,34,0.18); color: var(--yellow); }
    .badge.pausada, .badge.parado { background: rgba(248,81,73,0.18); color: var(--red); }
    .video-wrap { position: relative; background: #000; aspect-ratio: 16 / 9; width: 100%; }
    video { width: 100%; height: 100%; object-fit: contain; background: #000; display: block; }
    .ptz-bar { display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 10px 12px; background: #11161d; border-top: 1px solid var(--border); flex-wrap: wrap; }
    .ptz-pad { display: flex; gap: 8px; }
    .ptz-btn { width: 42px; height: 38px; border-radius: 8px; border: 1px solid var(--border); background: #21262d; color: var(--text); font-size: 1.1rem; cursor: pointer; }
    .ptz-btn:active { background: var(--blue); color: #000; }
    .card-foot { display: flex; justify-content: space-between; align-items: center; padding: 8px 12px; font-size: 0.78rem; color: var(--muted); }
  </style>
</head>
<body>
  <header>
    <h1 id="pageTitle">📹 Câmeras Ao Vivo</h1>
    <button class="btn" onclick="reloadAll()">↻ Recarregar</button>
  </header>
  <main>
    <div class="grid" id="camGrid"><div style="color:var(--muted); padding:20px; text-align:center;">Carregando câmera(s)...</div></div>
  </main>
  <script>
    const TOKEN = __SHARE_TOKEN_JSON__;
    const players = {};
    const retryTimers = {};
    const stallTimers = {};
    const lastStreamGen = {};
    const camStateMap = {};
    const camPausedMap = {};
    const lastTimeCheck = {};
    let camsMeta = [];

    function scheduleReload(camId, delayMs = 3000) {
      if (retryTimers[camId]) return;
      retryTimers[camId] = setTimeout(() => {
        delete retryTimers[camId];
        initPlayer(camId);
      }, delayMs);
    }

    function initPlayer(camId) {
      const video = document.getElementById("vid-" + camId);
      if (!video) return;
      if (retryTimers[camId]) { clearTimeout(retryTimers[camId]); delete retryTimers[camId]; }
      if (stallTimers[camId]) { clearTimeout(stallTimers[camId]); delete stallTimers[camId]; }
      if (players[camId]) { try { players[camId].destroy(); } catch (e) {} delete players[camId]; }
      const src = `/w/${TOKEN}/hls/${camId}/index.m3u8?t=` + Date.now();
      if (Hls.isSupported()) {
        const hls = new Hls({
          liveSyncDurationCount: 3,
          liveMaxLatencyDurationCount: 8,
          maxBufferLength: 16,
          fragLoadingMaxRetry: 6,
          manifestLoadingMaxRetry: 6,
          enableWorker: true,
          lowLatencyMode: true,
        });
        hls.loadSource(src);
        hls.attachMedia(video);
        hls.on(Hls.Events.MANIFEST_PARSED, () => video.play().catch(() => {}));
        hls.on(Hls.Events.ERROR, (ev, data) => {
          if (!data.fatal) return;
          if (data.type === Hls.ErrorTypes.MEDIA_ERROR) {
            try { hls.recoverMediaError(); return; } catch (e) {}
          }
          scheduleReload(camId, 3000);
        });
        players[camId] = hls;
      } else if (video.canPlayType("application/vnd.apple.mpegurl")) {
        video.onerror = () => scheduleReload(camId, 3000);
        video.onended = () => scheduleReload(camId, 2000);
        video.onstalled = () => {
          if (stallTimers[camId]) clearTimeout(stallTimers[camId]);
          const lastT = video.currentTime;
          stallTimers[camId] = setTimeout(() => {
            if (video.currentTime === lastT && !video.paused) scheduleReload(camId, 500);
          }, 7000);
        };
        video.onplaying = () => {
          if (stallTimers[camId]) { clearTimeout(stallTimers[camId]); delete stallTimers[camId]; }
        };
        video.src = src;
        video.play().catch(() => {});
      }
    }

    function toggleMute(camId) {
      const v = document.getElementById("vid-" + camId);
      const b = document.getElementById("mute-" + camId);
      if (!v) return;
      v.muted = !v.muted;
      if (!v.muted) v.play().catch(() => {});
      if (b) b.textContent = v.muted ? "🔇" : "🔊";
    }

    function reloadAll() { camsMeta.forEach(c => { if (!c.paused) initPlayer(c.id); }); }

    function toggleFs(camId) {
      const v = document.getElementById("vid-" + camId);
      if (!v) return;
      if (v.requestFullscreen) v.requestFullscreen();
      else if (v.webkitEnterFullscreen) v.webkitEnterFullscreen();
    }

    async function ptz(camId, dir) {
      const el = document.getElementById("ptz-" + camId);
      if (el) el.textContent = "Movendo...";
      try {
        const res = await fetch(`/w/${TOKEN}/api/ptz/${camId}/${dir}`, { method: "POST" });
        const d = await res.json();
        if (el) el.textContent = d.ok ? "✅ OK" : ("⚠️ " + (d.msg || "erro"));
      } catch (e) { if (el) el.textContent = "⚠️ Erro"; }
    }

    async function refresh() {
      try {
        const res = await fetch(`/w/${TOKEN}/api/status`);
        if (res.status === 403 || res.status === 404) {
          document.getElementById("camGrid").innerHTML = `<div style="padding:24px;text-align:center;color:#ff7b72;">🔒 Este link expirou ou foi revogado.</div>`;
          return;
        }
        const data = await res.json();
        document.getElementById("pageTitle").textContent = "📹 " + (data.share.label || "Câmeras Ao Vivo");
        const grid = document.getElementById("camGrid");
        if (data.cameras.length === 1) grid.classList.add("single");
        if (camsMeta.length === 0) {
          camsMeta = data.cameras;
          grid.innerHTML = "";
          camsMeta.forEach(c => {
            const card = document.createElement("div");
            card.className = "card";
            card.innerHTML = `
              <div class="card-head">
                <strong>${c.name}</strong>
                <span class="badge ${c.state}" id="badge-${c.id}">${c.state}</span>
              </div>
              <div class="video-wrap">
                <video id="vid-${c.id}" controls muted playsinline autoplay></video>
              </div>
              ${c.has_ptz ? `
              <div class="ptz-bar">
                <div class="ptz-pad">
                  <button class="ptz-btn" onclick="ptz('${c.id}','left')">⬅</button>
                  <button class="ptz-btn" onclick="ptz('${c.id}','up')">⬆</button>
                  <button class="ptz-btn" onclick="ptz('${c.id}','stop')">⏹</button>
                  <button class="ptz-btn" onclick="ptz('${c.id}','down')">⬇</button>
                  <button class="ptz-btn" onclick="ptz('${c.id}','right')">➡</button>
                </div>
                <span id="ptz-${c.id}" style="font-size:0.78rem; color:var(--muted);">PTZ 360°</span>
              </div>` : ``}
              <div class="card-foot">
                <span id="info-${c.id}">${c.paused ? "Câmera pausada pelo proprietário" : "Ao vivo"}</span>
                <div style="display:flex; gap:6px;">
                  <button class="btn" id="mute-${c.id}" title="Ativar/Desativar Som" onclick="toggleMute('${c.id}')">🔇</button>
                  <button class="btn" onclick="initPlayer('${c.id}')">↻</button>
                  <button class="btn" onclick="toggleFs('${c.id}')">⛶ Tela Cheia</button>
                </div>
              </div>`;
            grid.appendChild(card);
            lastStreamGen[c.id] = c.stream_gen || 0;
            camStateMap[c.id] = c.state;
            camPausedMap[c.id] = !!c.paused;
            if (!c.paused) initPlayer(c.id);
          });
        } else {
          data.cameras.forEach(c => {
            camStateMap[c.id] = c.state;
            camPausedMap[c.id] = !!c.paused;
            const b = document.getElementById("badge-" + c.id);
            if (b) { b.textContent = c.state; b.className = "badge " + c.state; }
            const inf = document.getElementById("info-" + c.id);
            if (inf) inf.textContent = c.paused ? "Câmera pausada pelo proprietário" : "Ao vivo";
            if (!c.paused && c.state === "online" && c.stream_gen > 0 && lastStreamGen[c.id] !== c.stream_gen) {
              lastStreamGen[c.id] = c.stream_gen;
              initPlayer(c.id);
            }
          });
        }
      } catch (e) {}
    }

    function checkMobileLiveHealth() {
      if (document.hidden) return;
      camsMeta.forEach(c => {
        const cid = c.id;
        if (camPausedMap[cid] || camStateMap[cid] !== "online") return;
        const v = document.getElementById("vid-" + cid);
        if (!v) return;
        const hls = players[cid];
        if (hls && typeof hls.liveSyncPosition === "number" && hls.liveSyncPosition > 0 && v.currentTime > 0 && (hls.liveSyncPosition - v.currentTime) > 15) {
          try { v.currentTime = hls.liveSyncPosition; v.play().catch(() => {}); } catch (e) {}
          lastTimeCheck[cid] = { t: v.currentTime, stuck: 0 };
          return;
        }
        const prev = lastTimeCheck[cid] || { t: -1, stuck: 0 };
        if (v.ended || v.readyState < 2 || v.currentTime === prev.t) {
          prev.stuck += 1;
          if (prev.stuck >= 2) {
            prev.stuck = 0;
            initPlayer(cid);
          }
        } else {
          prev.t = v.currentTime;
          prev.stuck = 0;
          if (v.paused) v.play().catch(() => {});
        }
        lastTimeCheck[cid] = prev;
      });
    }

    document.addEventListener("visibilitychange", () => {
      if (document.hidden) return;
      camsMeta.forEach(c => {
        const cid = c.id;
        if (camPausedMap[cid] || camStateMap[cid] !== "online") return;
        const v = document.getElementById("vid-" + cid);
        const hls = players[cid];
        if (v && hls && typeof hls.liveSyncPosition === "number" && hls.liveSyncPosition > 0) {
          try { v.currentTime = hls.liveSyncPosition; v.play().catch(() => {}); } catch (e) { initPlayer(cid); }
        } else if (v && (v.ended || v.readyState < 2)) {
          initPlayer(cid);
        }
      });
    });

    refresh();
    setInterval(refresh, 5000);
    setInterval(checkMobileLiveHealth, 5000);
  </script>
</body>
</html>"""


@app.route("/api/shares", methods=["GET", "POST"])
@require_auth
def api_shares():
    local_origin = request.host_url.rstrip("/")
    if request.method == "POST":
        body = request.get_json(silent=True) or {}
        scope = str(body.get("scope", "all")).strip()
        allow_ptz = bool(body.get("allow_ptz", False))
        ttl_hours = float(body.get("ttl_hours", 24) or 0)
        label = str(body.get("label", "")).strip()
        try:
            item = create_share(scope=scope, allow_ptz=allow_ptz, ttl_hours=ttl_hours, label=label)
            return jsonify({"ok": True, "share": format_share_item(item, local_origin), "tunnel": TUNNEL_STATE})
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
    with _SHARES_LOCK:
        raw_items = list(SHARES.values())
    formatted = [format_share_item(it, local_origin) for it in raw_items]
    formatted = [x for x in formatted if not x["expired"]]
    formatted.sort(key=lambda x: x["created_at"], reverse=True)
    return jsonify({"tunnel": TUNNEL_STATE, "shares": formatted})


@app.route("/api/shares/<token>", methods=["DELETE"])
@require_auth
def api_revoke_share(token):
    ok = revoke_share(token)
    return jsonify({"ok": ok})


@app.route("/api/tunnel/toggle", methods=["POST"])
@require_auth
def api_tunnel_toggle():
    body = request.get_json(silent=True) or {}
    enabled = bool(body.get("enabled", not TUNNEL_STATE["enabled"]))
    set_tunnel_enabled(enabled)
    return jsonify({"ok": True, "tunnel": TUNNEL_STATE})


@app.route("/api/qr/<token>.svg")
@require_auth
def api_share_qr_svg(token):
    item = get_valid_share(token)
    if not item:
        abort(404)
    local_origin = request.host_url.rstrip("/")
    info = format_share_item(item, local_origin)
    target_url = info["local_url"] if request.args.get("mode") == "local" else (info["public_url"] or info["local_url"])
    buf = io.BytesIO()
    segno.make(target_url, error="m").save(buf, kind="svg", scale=6, border=2, dark="#0d1117", light="#ffffff")
    resp = Response(buf.getvalue(), mimetype="image/svg+xml")
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@app.route("/w/<token>")
def share_watch_page(token):
    item = get_valid_share(token)
    if not item:
        return Response(
            "<!DOCTYPE html><html lang='pt-BR'><head><meta charset='UTF-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
            "<title>Link Inválido</title><style>body{font-family:system-ui,sans-serif;background:#0d1117;color:#e6edf3;display:flex;"
            "align-items:center;justify-content:center;min-height:100vh;padding:20px;text-align:center;}.box{max-width:400px;background:#161b22;"
            "border:1px solid #30363d;border-radius:12px;padding:24px;}</style></head><body><div class='box'><h2>🔒 Link Expirado ou Revogado</h2>"
            "<p style='color:#8b949e;margin-top:10px;'>Peça um novo QR Code ao proprietário do DVR.</p></div></body></html>",
            403,
            mimetype="text/html",
        )
    return Response(SHARE_HTML_PAGE.replace("__SHARE_TOKEN_JSON__", json.dumps(token)), mimetype="text/html")


@app.route("/w/<token>/api/status")
def share_watch_status(token):
    item = get_valid_share(token)
    if not item:
        return jsonify({"error": "Link inválido ou expirado"}), 403
    scope = item["scope"]
    allow_ptz = bool(item.get("allow_ptz", False))
    cams_out = []
    for cam in CAMERAS:
        cid = cam["id"]
        if scope != "all" and scope != cid:
            continue
        st = DVR_STATUS.get(cid, {})
        cset = get_cam_setting(cid)
        cams_out.append({
            "id": cid,
            "name": cam["name"],
            "state": st.get("state", "desconhecido"),
            "stream_gen": st.get("stream_gen", 0),
            "paused": cset["paused"],
            "has_ptz": allow_ptz and (cid in PTZ_CONTROLLERS),
        })
    return jsonify({
        "share": {
            "label": item.get("label") or _cam_label_for_scope(scope),
            "scope": scope,
            "allow_ptz": allow_ptz,
            "expires_at": item.get("expires_at"),
        },
        "cameras": cams_out,
    })


@app.route("/w/<token>/hls/<cam_id>/<path:filename>")
def share_watch_hls(token, cam_id, filename):
    item = get_valid_share(token)
    if not item:
        abort(403)
    if item["scope"] != "all" and item["scope"] != cam_id:
        abort(403)
    cam_dir = os.path.join(HLS_DIR, cam_id)
    if not os.path.isdir(cam_dir):
        abort(404)
    resp = send_from_directory(cam_dir, filename)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@app.route("/w/<token>/api/ptz/<cam_id>/<direction>", methods=["POST"])
def share_watch_ptz(token, cam_id, direction):
    item = get_valid_share(token)
    if not item or not item.get("allow_ptz"):
        return jsonify({"ok": False, "msg": "PTZ não permitido neste link"}), 403
    if item["scope"] != "all" and item["scope"] != cam_id:
        return jsonify({"ok": False, "msg": "Câmera não autorizada neste link"}), 403
    ptz = PTZ_CONTROLLERS.get(cam_id)
    if not ptz:
        return jsonify({"ok": False, "msg": "PTZ não configurado"}), 404
    cam_cfg = next((c for c in CAMERAS if c["id"] == cam_id), {})
    vecs = {"left": (-0.5, 0.0), "right": (0.5, 0.0), "up": (0.0, 0.5), "down": (0.0, -0.5)}
    if direction == "stop":
        ok, msg = ptz.stop()
        return jsonify({"ok": ok, "msg": msg})
    if direction not in vecs:
        return jsonify({"ok": False, "msg": "Direção inválida"}), 400
    x, y = vecs[direction]
    if cam_cfg.get("invert_x"):
        x = -x
    if cam_cfg.get("invert_y"):
        y = -y
    ok, msg = ptz.move(x, y, duration=0.45)
    return jsonify({"ok": ok, "msg": msg})


def _graceful_shutdown(signum, frame):
    log.info("🛑 Encerrando DVR com segurança...")
    STOP_EVENT.set()
    _stop_tunnel_proc()
    for rec in list(MOTION_RECORDERS.values()):
        try:
            rec.finalize_event("encerramento do DVR")
        except Exception:
            pass
    for p in list(DVR_PROCS.values()):
        try:
            p.send_signal(signal.SIGINT)
        except Exception:
            pass
    if GO2RTC_PROC and GO2RTC_PROC.poll() is None:
        GO2RTC_PROC.terminate()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _graceful_shutdown)
    signal.signal(signal.SIGINT, _graceful_shutdown)
    threading.Thread(target=init_cameras, daemon=True).start()
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False, threaded=True)

"""Direct HTTPS for the configured or detected VPS IPv4 address."""

import asyncio
import hashlib
import ipaddress
import logging
import os
from http.client import HTTPException
from http.server import ThreadingHTTPServer
import ssl
import subprocess
import tempfile
import time
from pathlib import Path
from urllib import request


PUBLIC_IPV4_URL = "https://api.ipify.org"
RENEW_BEFORE = 7 * 86400
WARN_BEFORE = 30 * 86400
TLS_CHECK_INTERVAL = 3600
logger = logging.getLogger(__name__)
# The standalone updater reads this container-local file with docker exec.
RUNTIME_IP_FILE = Path("/tmp/telegram-forwarder-webui-ip.json")


def validate_ip(value):
    try:
        address = ipaddress.IPv4Address(value)
    except ValueError as exc:
        raise ValueError("RELAY_VPS_IP 请填写 VPS 的 IPv4 地址，不要带协议或端口") from exc
    if address.is_unspecified or address.is_multicast or int(address) == 0xffffffff:
        raise ValueError("RELAY_VPS_IP 必须是可访问的主机地址")
    return str(address)


def resolve_ip(override):
    override = (override or "").strip()
    if override:
        return validate_ip(override), "手动配置"

    try:
        opener = request.build_opener(request.ProxyHandler({}))
        with opener.open(PUBLIC_IPV4_URL, timeout=5) as response:
            address = ipaddress.IPv4Address(response.read(64).decode("ascii").strip())
        if not address.is_global or address.is_multicast or address.is_reserved:
            raise ValueError("响应不是公网 IPv4")
    except (OSError, HTTPException, ValueError) as exc:
        raise ValueError("无法自动探测 VPS 公网 IPv4。请检查容器的 IPv4 出网，或手动设置 RELAY_VPS_IP。") from exc
    return str(address), "自动探测"


def certificate_expiry(cert):
    result = subprocess.run(
        ["openssl", "x509", "-in", str(cert), "-noout", "-enddate"],
        check=True, timeout=5, stdout=subprocess.PIPE,
    )
    label, _, value = result.stdout.decode("ascii").strip().partition("=")
    if label != "notAfter":
        raise ValueError("无法读取 WebUI HTTPS 证书有效期")
    return ssl.cert_time_to_seconds(value)


def issue_certificate(ip, cert, key, *, new_key=False):
    key_args = (["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc", "-keyout", str(key)]
                if new_key else ["-key", str(key)])
    subprocess.run([
        "openssl", "req", "-x509", *key_args, "-sha256", "-days", "365",
        "-subj", f"/CN={ip}", "-addext", f"subjectAltName=IP:{ip}",
        "-addext", "basicConstraints=critical,CA:FALSE", "-addext",
        "extendedKeyUsage=serverAuth", "-addext", "keyUsage=critical,digitalSignature",
        "-out", str(cert),
    ], check=True, timeout=30, stdout=subprocess.DEVNULL)


def tls_context(data, ip):
    # ip is canonicalized before any filesystem or subprocess use.
    ip = str(ipaddress.IPv4Address(ip))
    parent = data / "tls"
    dest = parent / ip
    parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    if not dest.exists():
        # Publish a complete pair or none.
        with tempfile.TemporaryDirectory(dir=parent) as temp:
            pair = Path(temp) / "pair"
            pair.mkdir(mode=0o700)
            issue_certificate(ip, pair / "cert.pem", pair / "key.pem", new_key=True)
            (pair / "key.pem").chmod(0o600)
            pair.rename(dest)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    cert, key = dest / "cert.pem", dest / "key.pem"
    expires_at = certificate_expiry(cert)
    if expires_at - time.time() <= RENEW_BEFORE:
        try:
            with tempfile.TemporaryDirectory(dir=dest) as temp:
                replacement = Path(temp) / "cert.pem"
                issue_certificate(ip, replacement, key)
                context.load_cert_chain(replacement, key)
                if certificate_expiry(replacement) <= time.time() + RENEW_BEFORE:
                    raise ValueError("新证书的有效期异常")
                os.replace(replacement, cert)
        except (OSError, ValueError, subprocess.SubprocessError):
            if expires_at <= time.time():
                raise
            logger.warning("WebUI HTTPS 证书续签失败，将继续重试", exc_info=True)
        else:
            logger.warning("WebUI HTTPS 证书已续签，首次访问请重新核对证书指纹。")
            return context
    context.load_cert_chain(cert, key)
    return context


def report_certificate(data, ip):
    cert = data / "tls" / ip / "cert.pem"
    expires_at = certificate_expiry(cert)
    sha256 = hashlib.sha256(ssl.PEM_cert_to_DER_cert(cert.read_text("ascii"))).hexdigest()
    print("HTTPS SHA256:", sha256, flush=True)
    print("HTTPS 证书到期:", time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(expires_at)), flush=True)
    if expires_at - time.time() <= WARN_BEFORE:
        logger.warning("WebUI HTTPS 证书将在 30 天内到期，预计在到期前 7 天自动续签。")
    return expires_at


async def maintain_certificate(server, data, ip, expires_at):
    warned = expires_at - time.time() <= WARN_BEFORE
    while True:
        await asyncio.sleep(TLS_CHECK_INTERVAL)
        remaining = expires_at - time.time()
        if remaining <= RENEW_BEFORE:
            try:
                context = await asyncio.to_thread(tls_context, data, ip)
                updated = await asyncio.to_thread(certificate_expiry, data / "tls" / ip / "cert.pem")
                if updated != expires_at:
                    server.context = context
                    expires_at = await asyncio.to_thread(report_certificate, data, ip)
                    warned = False
            except (OSError, ValueError, subprocess.SubprocessError):
                logger.exception("WebUI HTTPS 证书更新失败，将继续重试")
        elif remaining <= WARN_BEFORE and not warned:
            logger.warning("WebUI HTTPS 证书将在 30 天内到期，预计在到期前 7 天自动续签。")
            warned = True


class IPHTTPSServer(ThreadingHTTPServer):
    def __init__(self, addr, handler, ip, context):
        self.vps_ip = ip
        self.context = context
        super().__init__(addr, handler)

    def finish_request(self, request, client_address):
        # TLS negotiation happens in the request thread, not the accept loop.
        request.settimeout(10)
        try:
            conn = self.context.wrap_socket(request, server_side=True)
        except (ssl.SSLError, OSError):
            return
        with conn:
            conn.settimeout(30)
            try:
                super().finish_request(conn, client_address)
            finally:
                # Deliver early HTTP errors even when the peer is still sending a
                # request body. The accept-loop socket was detached by wrap_socket.
                conn.settimeout(1)
                try:
                    plain = conn.unwrap()
                except OSError:
                    self.shutdown_request(conn)
                else:
                    self.shutdown_request(plain)

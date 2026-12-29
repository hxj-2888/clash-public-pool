#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build deduplicated, anti-lag public Clash pools from upstream sources.

Runs locally or inside GitHub Actions (only dependency: pyyaml).
Each output YAML is self-contained with clean groups and rules, deduplicated by
connection fingerprint, and keeps ALL unique nodes in manual select groups while
capping auto url-test groups to avoid excessive background probing.
"""
import base64
import concurrent.futures
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter

import yaml

SOURCES = [
    # 15 基础池（01~14 分池 + 00 跨池合并池）
    ("01", "Ruk1ng", "https://raw.githubusercontent.com/Ruk1ng001/freeSub/main/clash.yaml"),
    ("02", "Sharedaily", "https://raw.githubusercontent.com/share-daily/node/main/clash.yaml"),
    ("03", "ermaozi_Reachable", "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/reachable/clash.yml?name=ermaozi-Reachable"),
    ("04", "Yy158", "https://raw.githubusercontent.com/yy1588133/proxy-pool/main/clash.yaml"),
    ("05", "Zhuhai", "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/clash_config.yaml"),
    ("06", "Yuge", "https://raw.githubusercontent.com/yugezhang27-bit/my-free-nodes/main/clash.yaml"),
    ("07", "FN_735754647", "https://735754647.github.io/Free-Nodes/clash.yaml"),
    ("08", "Udptoos", "https://nodes.udptoos.com/subscriptions/clash.yaml"),
    ("09", "ProxyPool", "https://proxypool.link/clash/proxies"),
    ("10", "Snake", "https://raw.githubusercontent.com/snakem982/proxypool/main/source/clash-meta-2.yaml"),
    ("11", "AutoM", "https://raw.githubusercontent.com/chengaopan/AutoMergePublicNodes/master/list.yml"),
    ("12", "Ripao", "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash"),
    ("13", "Vxiaov", "https://raw.githubusercontent.com/vxiaov/free_proxies/main/clash/clash.provider.yaml"),
    ("14", "Pawdroid", "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub"),
    # 扩增其他去重节点池（15~19）
    ("15", "NoMoreWalls", "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.yml"),
    ("16", "ermaozi_All", "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/clash.yml?name=ermaozi"),
    ("17", "anaer_BigPool", "https://raw.githubusercontent.com/anaer/Sub/main/clash.yaml"),
    ("18", "Eternity_SS", "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/Eternity"),
    ("19", "freefq", "https://raw.githubusercontent.com/freefq/free/master/v2"),
]


def mirror_urls(url: str) -> list[str]:
    urls = []
    if "raw.githubusercontent.com" in url:
        urls.append("https://gh-proxy.com/" + url)
    urls.append(url)
    return urls


def fetch_text(url: str, timeout: int = 18) -> str:
    last = None
    for cand in mirror_urls(url):
        for op in (
            urllib.request.build_opener(urllib.request.ProxyHandler({})),
            urllib.request.build_opener(),
        ):
            try:
                req = urllib.request.Request(cand, headers={"User-Agent": "clash.meta"})
                with op.open(req, timeout=timeout) as r:
                    return r.read().decode("utf-8", "ignore")
            except Exception as e:
                last = e
    raise RuntimeError(f"fetch failed {url}: {last}")


def _b64(s: str) -> str:
    s = s.strip().replace("-", "+").replace("_", "/")
    s += "=" * (-len(s) % 4)
    return base64.b64decode(s).decode("utf-8", "ignore")


def _b64url(s: str) -> bytes:
    s = s.strip().replace("-", "+").replace("_", "/")
    s += "=" * (-len(s) % 4)
    return base64.b64decode(s)


def parse_uri_line(line: str, idx: int) -> dict | None:
    line = line.strip()
    if "://" not in line:
        return None
    scheme, rest = line.split("://", 1)
    scheme = scheme.lower()
    try:
        if scheme == "ss":
            name = ""
            if "#" in rest:
                rest, frag = rest.split("#", 1)
                name = urllib.parse.unquote(frag)
            if "@" in rest:
                userinfo, hp = rest.rsplit("@", 1)
                if ":" not in userinfo:
                    userinfo = _b64(userinfo)
                cipher, password = userinfo.split(":", 1)
            else:
                dec = _b64(rest)
                cred, hp = dec.rsplit("@", 1)
                cipher, password = cred.split(":", 1)
            password = urllib.parse.unquote(password)
            hostport = hp.split("?")[0]
            if hostport.startswith("["):
                server, port_s = hostport.rsplit("]:", 1)
                server = server[1:]
            else:
                server, port_s = hostport.rsplit(":", 1)
            port = int(port_s)
            name = name or f"ss_{server}_{port}"
            return {
                "name": name, "type": "ss", "server": server, "port": port,
                "cipher": cipher.strip(), "password": password, "udp": True,
            }

        if scheme == "vmess":
            if "#" in rest:
                b64part, frag = rest.split("#", 1)
                d = json.loads(_b64(b64part))
                d["ps"] = urllib.parse.unquote(frag)
            else:
                d = json.loads(_b64(rest))
            server = str(d.get("add", ""))
            port = int(d.get("port", 0))
            p = {
                "name": str(d.get("ps") or f"vmess_{server}_{port}"),
                "type": "vmess", "server": server, "port": port,
                "uuid": str(d.get("id", "")), "alterId": int(d.get("aid") or 0),
                "cipher": str(d.get("scy") or "auto"), "udp": True,
            }
            if str(d.get("net", "tcp")).lower() in ("ws", "grpc", "h2"):
                p["network"] = str(d["net"])
                if p["network"] == "ws":
                    p["ws-opts"] = {"path": str(d.get("path") or "/"), "headers": {"Host": str(d.get("host") or server)}}
                if p["network"] == "grpc":
                    p["grpc-opts"] = {"grpc-service-name": str(d.get("path") or "")}
            if d.get("tls") in ("tls", True, "1"):
                p["tls"] = True
                if d.get("sni"):
                    p["servername"] = str(d["sni"])
            return p

        if scheme in ("trojan", "vless", "hysteria2", "hy2"):
            u = urllib.parse.urlsplit(line)
            server = u.hostname or ""
            port = int(u.port or (443 if scheme != "trojan" else 443))
            qs = urllib.parse.parse_qs(u.query)
            def q1(k, default=""):
                return qs.get(k, [default])[0]
            name = urllib.parse.unquote(u.fragment) if u.fragment else f"{scheme}_{server}_{port}"
            if scheme == "trojan":
                p = {"name": name, "type": "trojan", "server": server, "port": port, "password": urllib.parse.unquote(u.username or ""), "udp": True}
                if q1("sni"):
                    p["sni"] = q1("sni")
                if q1("allowInsecure") == "1" or q1("insecure") == "1":
                    p["skip-cert-verify"] = True
            elif scheme == "vless":
                p = {"name": name, "type": "vless", "server": server, "port": port, "uuid": urllib.parse.unquote(u.username or ""), "udp": True}
                flow = q1("flow")
                if flow:
                    p["flow"] = flow
                net = q1("type", "tcp")
                if net in ("ws", "grpc"):
                    p["network"] = net
                    if net == "ws":
                        p["ws-opts"] = {"path": q1("path", "/"), "headers": {"Host": q1("host", server)}}
                    else:
                        p["grpc-opts"] = {"grpc-service-name": q1("serviceName", "")}
                sec = q1("security", "none")
                if sec in ("tls", "reality"):
                    p["tls"] = True
                    if q1("sni"):
                        p["servername"] = q1("sni")
                    if sec == "reality" and q1("pbk"):
                        p["reality-opts"] = {"public-key": q1("pbk"), "short-id": q1("sid", "")}
                        if q1("fp"):
                            p["client-fingerprint"] = q1("fp")
            else:
                p = {"name": name, "type": "hysteria2", "server": server, "port": port, "password": urllib.parse.unquote(u.username or "")}
                if q1("obfs"):
                    p["obfs"] = q1("obfs")
                    if q1("obfs-password"):
                        p["obfs-password"] = q1("obfs-password")
                if q1("sni"):
                    p["sni"] = q1("sni")
                if q1("insecure") in ("1", "true"):
                    p["skip-cert-verify"] = True
            if not server or port <= 0 or port > 65535:
                return None
            return p
    except Exception:
        return None
    return None


ALLOWED_KEYS = {
    "name", "type", "server", "port", "udp", "network",
    "password", "username", "cipher", "uuid", "alterId", "alter-id",
    "tls", "sni", "servername", "skip-cert-verify", "fingerprint", "client-fingerprint",
    "alpn", "flow", "encryption", "tfo", "mptcp",
    "ws-opts", "grpc-opts", "h2-opts", "http-opts", "reality-opts", "reality-opts",
    "obfs", "obfs-password", "auth-str", "auth", "token",
    "protocol", "protocol-param", "obfs-param", "obfs_param",
    "up", "down", "private-key", "public-key", "pre-shared-key", "ip", "ipv6", "mtu", "reserved", "workers",
    "ip-version", "interface-name", "routing-mark", "dialer-proxy", "domains",
}
COMMON_EXTRA_TYPES = ("ss", "vmess", "vless", "trojan", "hysteria", "hysteria2", "http", "socks5", "tuic")


def sanitize_proxy(p) -> dict | None:
    if not isinstance(p, dict):
        return None
    t = str(p.get("type", "")).lower()
    server = str(p.get("server", "")).strip()
    try:
        port = int(p.get("port", 0))
    except Exception:
        return None
    if t not in COMMON_EXTRA_TYPES or not server:
        return None
    if port <= 0 or port > 65535 or server.lower() in ("127.0.0.1", "localhost", "0.0.0.0"):
        return None
    net = str(p.get("network", "tcp")).lower()
    if net not in ("tcp", "ws", "grpc", "h2", "hysteria", ""):
        # Exclude xhttp and other non-universal transports that fail on some mobile cores
        return None
    if "xhttp-opts" in p:
        return None
    if t == "hysteria2":
        p = {k: v for k, v in p.items() if k != "password" or isinstance(v, str)}
    clean = {k: v for k, v in p.items() if k in ALLOWED_KEYS}
    clean["type"] = t
    clean["port"] = port
    clean["name"] = str(clean.get("name") or f"{t}_{server}_{port}")
    # drop None / empty-dict noise values
    clean = {k: v for k, v in clean.items() if v is not None and v != {} and v != []}
    return clean


def dedup_key(p: dict) -> tuple:
    t = p.get("type", "")
    cred = (str(p.get("username", "")) + ":" if p.get("username") else "") + str(p.get("uuid") or p.get("password") or p.get("auth-str") or p.get("auth_str") or p.get("private-key") or "")
    extra = p.get("servername") or p.get("sni") or ""
    path = ""
    if isinstance(p.get("ws-opts"), dict):
        path = str(p["ws-opts"].get("path", ""))
    elif isinstance(p.get("grpc-opts"), dict):
        path = str(p["grpc-opts"].get("grpc-service-name", ""))
    return (t, str(p.get("server", "")).lower(), str(p.get("port")), str(cred), str(extra), path)


def dedupe_proxies(proxies: list) -> list[dict]:
    seen = set()
    used_names = set()
    out = []
    for raw in proxies:
        p = sanitize_proxy(raw)
        if not p:
            continue
        k = dedup_key(p)
        if k in seen:
            continue
        seen.add(k)
        nm = p["name"]
        cand = nm
        n = 2
        while cand in used_names:
            cand = f"{nm} #{n}"
            n += 1
        p["name"] = cand
        used_names.add(cand)
        out.append(p)
    return out


def sample_evenly(items: list[str], limit: int) -> list[str]:
    if len(items) <= limit:
        return items
    step = len(items) / limit
    return [items[int(i * step)] for i in range(limit)]


US_RE = re.compile(r"美国|美國|🇺🇸|\bUS\b|USA|America|Los\s*Angeles|San\s*Jose|Seattle|New\s*York|Dallas|Chicago", re.I)


def build_pool_config(proxies: list[dict]) -> dict:
    names = [p["name"] for p in proxies]
    auto_members = sample_evenly(names, 64)
    us_names = [n for n in names if US_RE.search(n)]
    ai_members = us_names[:80] if us_names else names[:80]

    groups = [
        {"name": "🚀 节点选择", "type": "select", "proxies": ["⚡ 自动优选", "🌐 Global", "🤖 AI 专用", "DIRECT"]},
        {"name": "🌐 Global", "type": "select", "proxies": names + ["DIRECT"]},
        {"name": "🤖 AI 专用", "type": "select", "proxies": ai_members + ["🌐 Global", "DIRECT"]},
    ]
    if auto_members:
        groups.append({
            "name": "⚡ 自动优选", "type": "url-test", "proxies": auto_members,
            "url": "https://www.gstatic.com/generate_204", "interval": 3600,
            "timeout": 5000, "tolerance": 100, "lazy": True,
        })
    groups[0]["proxies"].append("🌐 Global")
    # clean duplicates in group 0 preserving order
    seen0, clean0 = set(), []
    for x in groups[0]["proxies"]:
        if x not in seen0:
            seen0.add(x)
            clean0.append(x)
    groups[0]["proxies"] = clean0

    rules = [
        "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
        "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
        "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
        "IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
        "GEOIP,CN,DIRECT",
        "MATCH,🚀 节点选择",
    ]
    return {
        "mixed-port": 7890,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "unified-delay": True,
        "proxies": proxies,
        "proxy-groups": groups,
        "rules": rules,
    }


def load_source_proxies(item) -> tuple[str, str, list[dict]]:
    code, name, url = item
    txt = fetch_text(url)
    if "proxies:" in txt:
        try:
            d = yaml.safe_load(txt) or {}
            pr = d.get("proxies") or []
            if isinstance(pr, list) and pr:
                return code, name, dedupe_proxies(pr)
        except Exception:
            pass
    # try base64 / raw URI lines
    body = txt
    if "vmess://" not in body and "ss://" not in body and "vless://" not in body and "trojan://" not in body:
        try:
            body = _b64(txt)
        except Exception:
            body = txt
    out = []
    for i, line in enumerate(body.splitlines()):
        if "://" in line:
            p = parse_uri_line(line, i)
            if p:
                out.append(p)
    return code, name, dedupe_proxies(out)


def main() -> None:
    out_dir = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path("dedup_out")
    out_dir.mkdir(parents=True, exist_ok=True)

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for code, name, pr in ex.map(load_source_proxies, SOURCES):
            print(f"[{code}] {name}: deduped unique nodes = {len(pr)}", flush=True)
            results.append((code, name, pr))

    manifest = []
    all_unique_for_cross = []
    seen_cross = set()
    for code, name, pr in results:
        if not pr:
            print(f"[{code}] {name}: SKIPPED (0 valid nodes)")
            continue
        fn = f"{code}_{re.sub(r'[^A-Za-z0-9_]+', '_', name)}_dedup.yaml"
        cfg = build_pool_config(pr)
        (out_dir / fn).write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False, width=4096), encoding="utf-8")
        manifest.append({"code": code, "name": name, "file": fn, "count": len(pr)})
        for p in pr:
            k = dedup_key(p)
            if k not in seen_cross:
                seen_cross.add(k)
                all_unique_for_cross.append(p)

    # Cross-pool deduplicated pool (00): balanced per-source pre-sample + cap at ~600 for mobile usability
    balanced_pool = []
    seen_b = set()
    for code, name, pr in results:
        for p in pr[:35]:
            k = dedup_key(p)
            if k not in seen_b:
                seen_b.add(k)
                balanced_pool.append(p)
    cross_dedup = sample_evenly(balanced_pool, 600)
    cross_dedup = dedupe_proxies(cross_dedup)
    cross_cfg = build_pool_config(cross_dedup)
    cross_fn = "00_CrossPool_All_Dedup.yaml"
    (out_dir / cross_fn).write_text(yaml.safe_dump(cross_cfg, allow_unicode=True, sort_keys=False, width=4096), encoding="utf-8")
    manifest.insert(0, {"code": "00", "name": "跨池合并去重总池", "file": cross_fn, "count": len(cross_dedup)})
    print(f"[00] CrossPool_All_Dedup: total cross-pool unique nodes = {len(cross_dedup)}")

    (out_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print("Wrote", len(manifest), "deduped pool YAMLs to", out_dir)


if __name__ == "__main__":
    main()

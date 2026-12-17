#!/usr/bin/env python3
"""Aggregate and deduplicate the 5 public Clash proxy pools into GH_AllPublic.yaml."""

from __future__ import annotations

import copy
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import yaml

PUBLIC_POOLS = [
    {
        "uid": "GH_Snake",
        "tag": "T0",
        "url": "https://raw.githubusercontent.com/snakem982/proxypool/main/source/clash-meta-2.yaml",
    },
    {
        "uid": "GH_Yy158",
        "tag": "T1",
        "url": "https://raw.githubusercontent.com/yy1588133/proxy-pool/main/clash.yaml",
    },
    {
        "uid": "GH_AutoM",
        "tag": "T2",
        "url": "https://raw.githubusercontent.com/chengaopan/AutoMergePublicNodes/master/list.yml",
    },
    {
        "uid": "GH_Ripao",
        "tag": "T3",
        "url": "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash",
    },
    {
        "uid": "RKDgmA4wbtEX",
        "tag": "ermaozi",
        "url": "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/reachable/clash.yml?name=ermaozi-Reachable",
    },
]

INVALID_NAME_RE = re.compile(
    r"订阅|失效|导入|剩余流量|套餐到期|过期|重置|网址|更新|客户端|20倍|0\.1x|官网|群组|频道|tg|t\.me",
    re.IGNORECASE,
)

REGION_BUCKETS = [
    ("🇭🇰 港台地区", re.compile(r"香港|HK|HKT|Hong\s*Kong|台湾|台灣|TW|TWN|Taipei|Hinet|澳门|MO", re.IGNORECASE)),
    ("🇸🇬 日韩新地区", re.compile(r"日本|JP|JPN|Tokyo|Osaka|新加坡|SG|SGP|Singapore|韩国|KR|KOR|Seoul", re.IGNORECASE)),
    ("🇺🇸 美洲地区", re.compile(r"美国|US|USA|America|Los\s*Angeles|San\s*Jose|Seattle|New\s*York|Dallas|Chicago|Phoenix|Atlanta|加拿大|CA|CAN|墨西哥|MX|巴西|BR", re.IGNORECASE)),
]
OTHER_REGION_NAME = "🌍 欧美及其他"


def fetch_pool(pool: dict[str, str], timeout: int = 20) -> dict[str, Any]:
    """Fetch and parse YAML from an upstream subscription URL."""
    try:
        req = urllib.request.Request(
            pool["url"],
            headers={"User-Agent": "clash-verge/v2.0 (mihomo)"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
        data = yaml.safe_load(raw)
        if isinstance(data, dict) and isinstance(data.get("proxies"), list):
            return data
    except Exception as exc:
        print(f"[WARN] {pool['uid']} fetch failed: {exc}", file=sys.stderr)
    return {}


def proxy_dedup_key(proxy: dict[str, Any]) -> tuple[str, ...]:
    """Build a canonical deduplication key from protocol, endpoint, credentials, and transport."""
    ptype = str(proxy.get("type", "")).strip().lower()
    server = str(proxy.get("server", "")).strip().lower()
    port = str(proxy.get("port", "")).strip()

    if ptype in {"vless", "vmess", "tuic"}:
        cred = str(proxy.get("uuid", "")).strip().lower()
    elif ptype in {"socks5", "http"}:
        cred = f"{proxy.get('username', '')}:{proxy.get('password', '')}"
    elif ptype == "wireguard":
        cred = f"{proxy.get('private-key', '')}:{proxy.get('public-key', '')}"
    elif ptype == "hysteria":
        cred = str(proxy.get("auth_str") or proxy.get("auth-str") or "")
    else:
        cred = str(proxy.get("password", "")).strip()

    network = str(proxy.get("network", "")).strip().lower()
    sni = str(proxy.get("servername") or proxy.get("sni") or "").strip().lower()

    path = ""
    if isinstance(proxy.get("ws-opts"), dict):
        path = str(proxy["ws-opts"].get("path", "")).strip()
    elif isinstance(proxy.get("xhttp-opts"), dict):
        path = str(proxy["xhttp-opts"].get("path", "")).strip()
    elif isinstance(proxy.get("grpc-opts"), dict):
        path = str(proxy["grpc-opts"].get("grpc-service-name", "")).strip()

    return (ptype, server, port, cred, network, sni, path)


def build_aggregated_config() -> tuple[dict[str, Any], int]:
    """Aggregate, deduplicate, and package all 5 public pools into one Clash config."""
    seen_keys: set[tuple[str, ...]] = set()
    used_names: set[str] = set()
    dedup_proxies: list[dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=len(PUBLIC_POOLS)) as executor:
        loaded_pools = list(executor.map(fetch_pool, PUBLIC_POOLS))

    for pool, data in zip(PUBLIC_POOLS, loaded_pools):
        raw_proxies = data.get("proxies") or []
        for raw_p in raw_proxies:
            if not isinstance(raw_p, dict):
                continue
            name = str(raw_p.get("name", "")).strip()
            server = str(raw_p.get("server", "")).strip()
            port = raw_p.get("port")
            ptype = str(raw_p.get("type", "")).strip()
            if not name or not server or not port or not ptype or INVALID_NAME_RE.search(name):
                continue

            key = proxy_dedup_key(raw_p)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            node = copy.deepcopy(raw_p)
            candidate_name = name
            if candidate_name in used_names:
                candidate_name = f"{name} [{pool['tag']}]"
            idx = 2
            while candidate_name in used_names:
                candidate_name = f"{name} [{pool['tag']}-{idx}]"
                idx += 1
            node["name"] = candidate_name
            used_names.add(candidate_name)
            dedup_proxies.append(node)

    all_names = [p["name"] for p in dedup_proxies]
    bucket_nodes: dict[str, list[str]] = {name: [] for name, _ in REGION_BUCKETS}
    bucket_nodes[OTHER_REGION_NAME] = []

    for name in all_names:
        matched = False
        for bucket_name, pattern in REGION_BUCKETS:
            if pattern.search(name):
                bucket_nodes[bucket_name].append(name)
                matched = True
                break
        if not matched:
            bucket_nodes[OTHER_REGION_NAME].append(name)

    region_groups = []
    region_group_names = []
    for bucket_name in [*(n for n, _ in REGION_BUCKETS), OTHER_REGION_NAME]:
        nodes = bucket_nodes[bucket_name]
        if nodes:
            region_group_names.append(bucket_name)
            region_groups.append({"name": bucket_name, "type": "select", "proxies": nodes})

    proxy_groups = [
        {
            "name": "🚀 节点选择",
            "type": "select",
            "proxies": ["🌐 Global", *region_group_names, "DIRECT", *all_names],
        },
        {
            "name": "🌐 Global",
            "type": "select",
            "proxies": all_names,
        },
        *region_groups,
    ]

    config = {
        "mixed-port": 7897,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "unified-delay": True,
        "proxies": dedup_proxies,
        "proxy-groups": proxy_groups,
        "rules": [
            "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
            "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
            "GEOIP,CN,DIRECT",
            "MATCH,🚀 节点选择",
        ],
    }
    return config, len(dedup_proxies)


def main() -> int:
    config, count = build_aggregated_config()
    if count == 0:
        print("[ERROR] Aggregated 0 proxies, refusing to overwrite GH_AllPublic.yaml", file=sys.stderr)
        return 1
    out = Path(__file__).parent / "GH_AllPublic.yaml"
    out.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False, width=4096),
        encoding="utf-8",
    )
    print(f"Wrote {out} with {count} unique proxies.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

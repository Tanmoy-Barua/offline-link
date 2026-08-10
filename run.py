#!/usr/bin/env python3
from __future__ import annotations

import argparse
import socket
from pathlib import Path

from aiohttp import web

from offline_link.server import create_app


def local_ip() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Offline Link — local mesh messenger")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address")
    parser.add_argument("--port", type=int, default=8765, help="HTTP/WebSocket port")
    parser.add_argument(
        "--discovery-port",
        type=int,
        default=8766,
        help="UDP discovery port (use unique ports when running multiple nodes on one machine)",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory for identity, DB, downloads",
    )
    parser.add_argument(
        "--no-bluetooth",
        action="store_true",
        help="Disable Bluetooth LE transport",
    )
    args = parser.parse_args()

    data_dir = args.data_dir or (Path.cwd() / "data" / f"node-{args.port}")
    app = create_app(
        data_dir=data_dir,
        http_port=args.port,
        discovery_port=args.discovery_port,
        enable_bluetooth=not args.no_bluetooth,
    )

    ip = local_ip()
    print("Offline Link starting")
    print(f"  Local UI:   http://127.0.0.1:{args.port}")
    print(f"  LAN UI:     http://{ip}:{args.port}")
    print(f"  Data dir:   {data_dir}")
    print(f"  Discovery:  UDP {args.discovery_port}")
    print(f"  Bluetooth:  {'off' if args.no_bluetooth else 'on (BLE ~10m, allow permission if prompted)'}")
    print("Open the LAN URL on phones/laptops on the same Wi-Fi or hotspot (no internet needed).")
    print("Bluetooth links nearby Offline Link apps directly when Wi-Fi is weak or gone.")
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()

"""Run one API worker. No schema changes or background collection jobs."""
import ipaddress
import logging
import os

import uvicorn

from .service import create_app


def validate_host(value):
    address = ipaddress.IPv4Address(value)
    networks = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8")
    if not any(address in ipaddress.IPv4Network(network) for network in networks):
        raise ValueError("QMT_API_HOST must be an explicit private IPv4 or loopback address")
    return str(address)


def main():
    host = validate_host(os.environ.get("QMT_API_HOST", "127.0.0.1"))
    port = int(os.environ.get("QMT_API_PORT", "8086"))
    if not 1 <= port <= 65535:
        raise ValueError("Invalid QMT_API_PORT")
    dsn = os.environ.get("QMT_API_DSN") or os.environ.get("QMT_TRADE_RECORDS_POSTGRES_DSN")
    if not dsn:
        raise ValueError("QMT_API_DSN or QMT_TRADE_RECORDS_POSTGRES_DSN is required")
    logging.basicConfig(level=logging.INFO)
    # Pool library connection errors can contain DSN details; expose only our safe logs.
    logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)
    uvicorn.run(create_app(dsn), host=host, port=port, workers=1,
                access_log=False, proxy_headers=False)


if __name__ == "__main__":
    main()

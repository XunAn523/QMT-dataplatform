"""Disposable real broker, consensus, storage and warehouse containers for P7."""

from contextlib import ExitStack
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
COMPOSE = ROOT / "deploy/cluster/compose.lab.yml"
SYNC = "FIRST 1 (qmt_replica)"


def wait_for(check, *, seconds=90):
    until = time.monotonic() + seconds
    last = None
    while time.monotonic() < until:
        try:
            result = check()
            if result:
                return result
        except Exception as exc:
            last = exc
        time.sleep(1)
    raise RuntimeError(f"lab readiness timeout in {check.__name__}") from last


class Lab:
    def __init__(self):
        self.project = "qmtp7-" + uuid4().hex[:10]
        self.env = dict(os.environ, QMT_PG_PASSWORD=secrets.token_hex(20),
                        QMT_CH_PASSWORD=secrets.token_hex(20), QMT_S3_KEY=secrets.token_hex(12),
                        QMT_S3_SECRET=secrets.token_hex(24))
        with ExitStack() as stack:
            ports = [f"QMT_{kind}_{i}" for kind in ("KAFKA", "ETCD") for i in range(1, 4)]
            ports += ["QMT_CH_1", "QMT_CH_2", "QMT_PG_PORT", "QMT_PG_REPLICA_PORT", "QMT_RGW_PORT"]
            for variable in ports:
                sock = stack.enter_context(socket.socket())
                # Preserve loopback endpoints across stop/start and stay outside ephemeral mappings.
                for _ in range(128):
                    port = 20000 + secrets.randbelow(9000)
                    try:
                        sock.bind(("127.0.0.1", port))
                        break
                    except OSError:
                        continue
                else:
                    raise RuntimeError("no free laboratory listener port found")
                self.env[variable] = str(port)

    def cmd(self, *args, timeout=90):
        argv = ["docker", "compose", "--ansi", "never", "-p", self.project, "-f", str(COMPOSE), *args]
        return subprocess.run(argv, cwd=ROOT, env=self.env, timeout=timeout, check=True,
                              capture_output=True, text=True, encoding="utf-8", errors="replace").stdout.strip()

    def __enter__(self):
        try:
            self.start("etcd-1", "etcd-2", "etcd-3", "pg", "pg-replica")
        except subprocess.CalledProcessError as exc:
            diagnostic = exc.stderr
            for key in ("QMT_PG_PASSWORD", "QMT_CH_PASSWORD", "QMT_S3_KEY", "QMT_S3_SECRET"):
                diagnostic = diagnostic.replace(self.env[key], "[generated-lab-secret]")
            self.__exit__()
            raise RuntimeError(diagnostic) from exc
        except Exception:
            self.__exit__()
            raise
        return self

    def __exit__(self, *exc):
        self.cmd("down", "--volumes", "--remove-orphans", timeout=90)

    def start(self, *services):
        self.cmd("up", "-d", "--pull", "never", *services, timeout=200)

    def port(self, service, port):
        host, value = self.cmd("port", service, str(port)).split(":")
        if host != "127.0.0.1":
            raise RuntimeError("P7 exposes lab services only on loopback")
        return int(value)

    def bootstrap_kafka(self, config):
        from confluent_kafka.admin import AdminClient
        admin = AdminClient(config)
        def ready():
            metadata = admin.list_topics(timeout=4)
            return len(metadata.brokers) == 3 and metadata.controller_id in metadata.brokers
        return wait_for(ready, seconds=150)

    @property
    def brokers(self):
        return { "bootstrap.servers": ",".join(
            f"127.0.0.1:{self.env[f'QMT_KAFKA_{i}']}" for i in range(1, 4)),
            "log_level": 0 }

    def urls(self):
        return [f"http://127.0.0.1:{self.port(f'etcd-{i}', 2379)}" for i in range(1, 4)]

    def dsn(self, service):
        return (f"host=127.0.0.1 port={self.port(service,5432)} "
                f"user=postgres dbname=qmt password={self.env['QMT_PG_PASSWORD']}")

    def bootstrap_postgres(self):
        import psycopg
        primary_dsn = wait_for(lambda: self.dsn("pg"))
        standby_dsn = wait_for(lambda: self.dsn("pg-replica"))

        def init_primary():
            with psycopg.connect(primary_dsn, autocommit=True, connect_timeout=2) as db:
                if not db.execute("SELECT 1 FROM pg_stat_replication WHERE application_name='qmt_replica' "
                                  "AND state='streaming'").fetchone():
                    return False
                db.execute("ALTER SYSTEM SET synchronous_standby_names='FIRST 1 (qmt_replica)'")
                db.execute("SELECT pg_reload_conf()")
                return True
        wait_for(init_primary)
        return primary_dsn, standby_dsn

    def ch(self, service):
        from realtime.fit_archive.history import ClickHouse
        return wait_for(lambda: ClickHouse(host="127.0.0.1", port=self.port(service, 8123),
                                          username="qmt_lab", password=self.env["QMT_CH_PASSWORD"], timeout=20))

    def s3(self, *, read_timeout=8):
        import boto3
        from botocore.config import Config
        endpoint = f"http://127.0.0.1:{self.port('rgw', 7480)}"
        return boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                            aws_access_key_id=self.env["QMT_S3_KEY"],
                            aws_secret_access_key=self.env["QMT_S3_SECRET"],
                            config=Config(signature_version="s3v4", connect_timeout=3, read_timeout=read_timeout,
                                          retries={"total_max_attempts": 1},
                                          request_checksum_calculation="when_required",
                                          response_checksum_validation="when_required",
                                          s3={"addressing_style": "path"}))

    def image_ids(self):
        images = {"kafka": "apache/kafka:3.8.0", "etcd": "quay.io/coreos/etcd:v3.5.21",
                  "postgres": "postgres:16-alpine", "ceph": "quay.io/ceph/ceph:v19.2.3",
                  "clickhouse": "clickhouse/clickhouse-server:24.8"}
        return {name: {"tag": tag, "digest": subprocess.check_output(
            ["docker", "image", "inspect", tag, "--format", "{{.Id}}"],
            text=True, timeout=30).strip()} for name, tag in images.items()}

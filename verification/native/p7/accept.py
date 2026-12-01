"""Run the P7 development gate against fresh real infrastructure containers."""

import argparse
from dataclasses import asdict
from importlib.metadata import version
import json
from pathlib import Path
import platform
import sys
import subprocess
import traceback
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from confluent_kafka import libversion
from confluent_kafka.admin import AdminClient
import psycopg

from realtime.cluster.archive import Rgw, SharedArchive
from realtime.cluster.coordination import Coordinator, Etcd
from realtime.cluster.postgres import Postgres
from verification.native.p7.cases import kafka_replication, object_and_history, ownership, wal_and_failover, wire_contract
from verification.native.p7.lab import Lab, SYNC, wait_for
from verification.native.tools.verify import aggregate, digest, dump

BASELINE = "5e5f191e604ba19271893ba6f03ba378bb6000af"
SCOPE = "P7 real infrastructure and process faults in a single-host deployment lab"
REQUIRED = ("wire", "t13_owner", "t12_kafka", "t16_synchronous_decisions", "t16_t20_t21_shared_history",
            "t16_primary_failover", "standalone_regression")
DEPLOY = ("deploy/cluster", "deploy/ceph", "deploy/clickhouse")
CODE = ("realtime/cluster", "realtime/fit_archive", "verification/native/p7")


def frozen():
    paths = [ROOT / path for path in (
        "pyproject.toml", "verification/native/tools/verify.py", "verification/native/p4/test_archive.py",
        "verification/native/reports/20261201_p6_development/P6.result.json",
    )]
    for dirname in (*CODE, *DEPLOY):
        paths.extend(p for p in (ROOT / dirname).rglob("*") if p.suffix in {".py", ".sql", ".sh", ".xml", ".yml"})
    return {p.relative_to(ROOT).as_posix(): digest(p) for p in sorted(paths)}


def object_policy(lab):
    try:
        data = json.loads(lab.cmd("exec", "-T", "rgw", "sh", "-c",
            'CEPH_CONF=/tmp/qmt-ceph/ceph.conf timeout 10 ceph osd dump -f json', timeout=22))
        pools = [pool for pool in data["pools"] if "rgw" in pool["pool_name"]]
        flags = set(data.get("flags", "").split(","))
        return (not {"pausewr", "pauserd", "full"} & flags
                and any(osd["up"] == 1 and osd["in"] == 1 for osd in data["osds"])
                and all(pool["size"] == pool["min_size"] == 1 for pool in pools))
    except (ValueError, RuntimeError, OSError, KeyError, subprocess.SubprocessError):
        return False


def initialize(lab):
    env = SimpleNamespace(lab=lab)
    env.authority = Etcd(lab.urls(), "acceptance", timeout=4)
    wait_for(lambda: env.authority.snapshot("absent") is None, seconds=90)
    primary, env.standby_dsn = lab.bootstrap_postgres()

    def sync_ready():
        with psycopg.connect(primary, autocommit=True, connect_timeout=2) as db:
            return db.execute("SELECT current_setting('synchronous_standby_names')=%s AND EXISTS "
                              "(SELECT 1 FROM pg_stat_replication WHERE application_name='qmt_replica' "
                              "AND state='streaming' AND sync_state='sync')", (SYNC,)).fetchone()[0]
    wait_for(sync_ready)
    env.store = Postgres(primary, env.authority, synchronous_standbys=SYNC, timeout_ms=16000)
    env.uncertain_store = Postgres(primary, env.authority, synchronous_standbys=SYNC, timeout_ms=3000)
    wait_for(lambda: not env.store.migrate(), seconds=80)
    env.coordinator = Coordinator(env.authority, env.store)
    return env


def transport(env):
    lab = env.lab
    services = ("kafka-1", "kafka-2", "kafka-3")
    try:
        lab.start(*services)
        lab.bootstrap_kafka(lab.brokers)
        env.admin = AdminClient(lab.brokers)
        return kafka_replication(env)
    finally:
        lab.cmd("stop", "-t", "3", *services)


def shared_history(env):
    lab = env.lab
    lab.start("rgw", "ch-1", "ch-2")
    env.ch1, env.ch2 = lab.ch("ch-1"), lab.ch("ch-2")
    # First bucket creation starts lazy RGW data/index pools.
    bootstrap = wait_for(lambda: lab.s3(read_timeout=30))
    wait_for(lambda: bootstrap.list_buckets(), seconds=240)
    env.bucket = "qmt-p7-parquet"
    bootstrap.create_bucket(Bucket=env.bucket)
    bootstrap.put_bucket_versioning(Bucket=env.bucket, VersioningConfiguration={"Status": "Enabled"})
    warm = bootstrap.put_object(Bucket=env.bucket, Key="lab-readiness", Body=b"ceph-rgw-ready")
    with bootstrap.get_object(Bucket=env.bucket, Key="lab-readiness", VersionId=warm["VersionId"])["Body"] as response:
        assert response.read() == b"ceph-rgw-ready"
    env.s3 = lab.s3()
    wait_for(lambda: object_policy(lab))
    env.objects = Rgw(None, env.bucket, "lab-ceph-size1", lambda: object_policy(lab), client=env.s3)
    env.archive = SharedArchive(env.store, env.objects)
    return object_and_history(env)


def redact(message, lab):
    for key in ("QMT_PG_PASSWORD", "QMT_CH_PASSWORD", "QMT_S3_KEY", "QMT_S3_SECRET"):
        message = message.replace(lab.env[key], "[generated-lab-secret]")
    return message


def baseline_check(env):
    import os
    import subprocess

    variables = dict(os.environ, PYTHONUTF8="1", QMT_FIT_CH_HOST="127.0.0.1",
                     QMT_FIT_CH_PORT=str(env.lab.port("ch-1", 8123)),
                     QMT_FIT_CH_USER="qmt_lab", QMT_FIT_CH_PASSWORD=env.lab.env["QMT_CH_PASSWORD"])
    output = subprocess.run([sys.executable, "-m", "pytest", "-q", "--tb=short", "-o", "addopts=",
                             "verification/native/p4/test_archive.py",
                             "-k", "not clickhouse"], env=variables, cwd=ROOT, capture_output=True,
                            text=True, encoding="utf-8", errors="replace", timeout=90)
    if output.returncode or " passed" not in output.stdout:
        raise RuntimeError(output.stdout + output.stderr)
    predecessor = json.loads((ROOT / "verification/native/reports/20261201_p6_development/P6.result.json")
                             .read_text("utf-8"))
    assert predecessor["status"] == "PASS"
    return dict(p6_release_predecessor=predecessor["candidate_build"], standalone_archive=output.stdout.strip())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise ValueError("use a new report directory")
    source = frozen()
    lab = Lab()
    cases = {}
    print(f"P7 disposable project {lab.project}", flush=True)
    try:
        with lab:
            try:
                env = initialize(lab)
                identity = dict(baseline=BASELINE, sources=source, platform=platform.platform(),
                                images=lab.image_ids(), lib=libversion(),
                                packages={name: version(name) for name in
                                          ("confluent-kafka", "psycopg", "boto3", "httpx",
                                           "pyarrow", "clickhouse-connect")})
            except Exception:
                (out / "bootstrap_failure.txt").write_text(redact(traceback.format_exc(), lab), "utf-8")
                for service in ("rgw", "pg", "pg-replica", "keeper", "ch-1", "kafka-1", "etcd-1"):
                    try:
                        (out / (service + ".txt")).write_text(redact(
                            lab.cmd("logs", "--tail", "28", service), lab), "utf-8")
                    except Exception:
                        pass
                raise
            dump(out / "build_identity.json", identity)
            dump(out / "scope.json", dict(scope=SCOPE, kafka_brokers=3, etcd_members=3,
                pg_sync_standbys=1, pg_commit_ms=16000, pg_fault_commit_ms=3000, ceph_mon=1, ceph_osd=1, ceph_rgw=1, ch_replicas=2, keeper_members=1,
                host_failure_domains=1, independent_host_and_production_ha="UNVERIFIED"))
            candidate, profile = digest(out / "build_identity.json"), digest(out / "scope.json")
            for name, check in zip(REQUIRED, (
                wire_contract, ownership, transport, wal_and_failover, shared_history,
                lambda cfg: wal_and_failover(cfg, failover=True), baseline_check,
            ), strict=True):
                try:
                    detail = check(env)
                    status = "PASS"
                except Exception:
                    detail = {"failure": redact(traceback.format_exc(), lab)}
                    if name == "t16_t20_t21_shared_history":
                        for service in ("rgw", "ch-1", "ch-2"):
                            try:
                                detail[service] = redact(lab.cmd("logs", "--tail", "32", service), lab)
                            except subprocess.SubprocessError:
                                pass
                    status = "FAIL"
                print(name, status, flush=True)
                report = dict(candidate_build=candidate, profile_hash=profile, status=status, **detail)
                dump(out / (name + ".json"), report)
                cases[name] = report
    finally:
        if source != frozen():
            raise RuntimeError("candidate source changed during acceptance")

    plan = out / "P7.plan.json"
    evidence = out / "P7.evidence.json"
    dump(plan, dict(schema="qmt.acceptance-plan.v1", stage="P7", scope=SCOPE, required_cases=REQUIRED,
                    required_evidence=REQUIRED, candidate_build=candidate, profile_hash=profile))
    dump(evidence, dict(plan_sha256=digest(plan), candidate_build=candidate, profile_hash=profile,
        cases=[dict(id=name, report=name, status=cases[name]["status"], candidate_build=candidate,
                    profile_hash=profile) for name in REQUIRED],
        files={name: dict(path=name + ".json", sha256=digest(out / (name + ".json"))) for name in REQUIRED}))
    result = aggregate(plan, evidence, out / "P7.result.json")
    dump(out / "summary.json", dict(development=result["status"], production="UNVERIFIED",
                                    independent_host_faults="UNVERIFIED"))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

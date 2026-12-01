#!/usr/bin/env bash
# Disposable single-host test cluster. Only uses sparse files inside this container.
set -euo pipefail
trap 'for x in mon osd mgr rgw; do tail -10 /tmp/qmt-ceph/$x.log 2>/dev/null || true; done' ERR
base=/tmp/qmt-ceph
mkdir -p "$base"/{mon,mgr,osd,rgw}
fsid=$(cat /proc/sys/kernel/random/uuid)
ip=$(hostname -i | cut -d' ' -f1)
conf="$base/ceph.conf"
cat >"$conf" <<EOF
[global]
fsid = $fsid
mon initial members = lab
mon host = v1:$ip:6789
auth cluster required = cephx
auth service required = cephx
auth client required = cephx
keyring = $base/ceph.\$name.keyring
auth allow insecure global id reclaim = false
osd pool default size = 1
osd pool default min size = 1
osd pool default pg num = 4
osd pool default pgp num = 4
osd pool default pg autoscale mode = off
mon allow pool size one = true
mon warn on pool no redundancy = false
osd op num threads per shard = 1
osd op num shards = 2
rgw thread pool size = 8
osd memory target = 536870912
osd memory target autotune = false
[mon.lab]
mon data = $base/mon
[mgr.lab]
mgr data = $base/mgr
[osd.0]
osd data = $base/osd
bluestore block path = $base/block
[client.rgw.lab]
rgw data = $base/rgw
rgw frontends = beast port=7480
EOF
export CEPH_CONF="$conf"
monmaptool --create --add lab "$ip:6789" --fsid "$fsid" "$base/monmap"
umask 077
ceph-authtool --create-keyring "$base/ceph.mon.lab.keyring" --gen-key -n mon. --cap mon 'allow *'
ceph-authtool --create-keyring "$base/ceph.client.admin.keyring" --gen-key -n client.admin \
    --cap mon 'allow *' --cap mgr 'allow *' --cap osd 'allow *'
ceph-authtool "$base/ceph.mon.lab.keyring" --import-keyring "$base/ceph.client.admin.keyring"
ceph-mon --mkfs -i lab --monmap "$base/monmap" --keyring "$base/ceph.mon.lab.keyring"
ceph-mon -f -i lab >"$base/mon.log" 2>&1 &
echo $! >"$base/mon.pid"
for i in {1..30}; do timeout 2 ceph -s >/dev/null 2>&1 && break; sleep 1; done
ceph -s >/dev/null
ceph auth get-or-create mgr.lab mon 'allow profile mgr' osd 'allow *' -o "$base/ceph.mgr.lab.keyring"
ceph-mgr -f -i lab >"$base/mgr.log" 2>&1 &
echo $! >"$base/mgr.pid"
osd_uuid=$(cat /proc/sys/kernel/random/uuid)
ceph osd create "$osd_uuid" 0
ceph auth get-or-create osd.0 mon 'allow profile osd' osd 'allow *' mgr 'allow profile osd' \
    -o "$base/ceph.osd.0.keyring"
truncate -s 3G "$base/block"
ceph-osd --mkfs -i 0 --osd-uuid "$osd_uuid"
ceph osd crush add osd.0 1 host=lab
ceph-osd -f -i 0 --osd-mclock-skip-benchmark=true >"$base/osd.log" 2>&1 &
echo $! >"$base/osd.pid"
echo "Waiting for the lab OSD to join"
ready=0
for i in {1..60}; do
    status=$(timeout 12 ceph -s -f json 2>/dev/null || true)
    if grep -Eq '"num_up_osds"[[:space:]]*:[[:space:]]*1' <<< "$status"; then
        ready=1
        break
    fi
    sleep 1
done
if [ "$ready" -ne 1 ]; then
    echo "OSD did not join: $status" >&2
    exit 1
fi
echo "OSD joined; creating lab S3 user"
ceph auth get-or-create client.rgw.lab mon 'allow rw' osd 'allow rwx' mgr 'allow rw' \
    -o "$base/ceph.client.rgw.lab.keyring"
timeout 140 radosgw-admin -n client.rgw.lab user create --uid=qmt --display-name=QMT-Lab --access-key="$QMT_S3_KEY" \
    --secret-key="$QMT_S3_SECRET" >/dev/null
echo "Starting lab RGW"
radosgw -f -n client.rgw.lab >"$base/rgw.log" 2>&1 &
echo $! >"$base/rgw.pid"
touch "$base/ready"
for proc in mon mgr osd rgw; do
    test -s "$base/$proc.pid"
done
wait -n
for component in mon mgr osd rgw; do
    tail -12 "$base/$component.log" || true
done
exit 1

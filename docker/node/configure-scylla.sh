#!/bin/bash

# Configure Scylla for this node: Jepsen with --no-install-scylla
# (scylla.sc.db) never writes scylla.yaml. Runs at every
# boot; idempotent.
echo "Configuring scylla.yaml" >> /var/log/jepsen-setup.log
YAML=/etc/scylla/scylla.yaml
sed -i \
    -e "s/^listen_address:.*/listen_address: $(hostname)/" \
    -e "s/^rpc_address:.*/rpc_address: $(hostname)/" \
    -e 's/- seeds:.*/- seeds: "n1"/' \
    "$YAML"
# Racks: since 2026-11-18 (SCYLLADB-6372) an SC keyspace needs one rack per
# replica. Three racks for RF 3: n1,n4 / n2,n5 / n3. A rack with two nodes
# keeps tablet moves and decommissions possible; n3 is the last node of its rack
# and cannot be decommissioned.
N=$(hostname | tr -dc '0-9')
sed -i 's/^endpoint_snitch:.*/endpoint_snitch: GossipingPropertyFileSnitch/' "$YAML"
printf 'dc=datacenter1\nrack=rack%s\n' "$(( (N - 1) % 3 + 1 ))" > /etc/scylla/cassandra-rackdc.properties
grep -q '^cluster_name:' "$YAML" || \
    printf "\ncluster_name: 'jepsen'\n" >> "$YAML"
grep -q '^experimental_features:' "$YAML" || \
    printf '\nexperimental_features:\n    - strongly-consistent-tables\n' >> "$YAML"
# SCYLLADB-4853: after a SIGKILL a node can refuse to start with "segments [...]
# could not be read in full". Jepsen kills every node at the end of a run, so
# without this no second run starts. It may drop committed entries: triage any
# anomaly after a kill and restart against 4853 first (doc/triage.md).
grep -q '^strongly_consistent_tables_start_on_damaged_commitlog:' "$YAML" || \
    printf '\nstrongly_consistent_tables_start_on_damaged_commitlog: true\n' >> "$YAML"
# Several nodes share one host: 2 shards, 2 GiB, overprovisioned (what Jepsen's
# own /etc/default/scylla-server template used to set).
printf 'CPUSET="--smp 2"\n' > /etc/scylla.d/cpuset.conf
printf 'MEM_CONF="--memory 2G --overprovisioned"\n' > /etc/scylla.d/memory.conf

# JEPSEN_LAZYFS (`JEPSEN_LAZYFS=1 bash docker/bin/env-recreate`): the data
# directory on lazyfs, at the paths jepsen.lazyfs uses, so Jepsen's --lazyfs can
# drop un-fsynced writes on kill. lazyfs needs two settings: the maintenance
# socket off the mount (no sockets on it), and commitlog_use_o_dsync off: FUSE
# does not sync an O_DSYNC write that Linux AIO completes asynchronously, so
# lazyfs would drop commitlog writes Scylla took as durable.
if [ -n "${JEPSEN_LAZYFS:-}" ]; then
    L=/var/lib/scylla.lazyfs
    mkdir -p "$L/data" /var/lib/scylla-socket
    # The package's empty data directories, once.
    [ -n "$(ls -A "$L/data")" ] || cp -a /var/lib/scylla/. "$L/data/"
    printf '%s\n' \
        '[faults]' "fifo_path=\"$L/fifo\"" '' \
        '[cache]' 'apply_eviction=false' '' \
        '[cache.simple]' 'custom_size="0.5GB"' 'blocks_per_page=1' '' \
        '[filesystem]' "logfile=\"$L/log\"" 'log_all_operations=false' \
        > "$L/config"
    touch "$L/log"
    # A unit, not a daemon started here: one started here does not outlive
    # the exec of systemd that follows.
    printf '%s\n' \
        '[Unit]' 'Description=lazyfs over /var/lib/scylla' '' \
        '[Service]' 'WorkingDirectory=/opt/jepsen/lazyfs/lazyfs' \
        '# One backing fd per file Scylla opens; 1024 aborts a memtable flush.' \
        'LimitNOFILE=1048576' \
        '# -s: one FUSE thread. With several, an ftruncate under load never' \
        '# returned (Scylla stuck in D state); later lazyfs offers this option.' \
        "ExecStart=/opt/jepsen/lazyfs/lazyfs/build/lazyfs /var/lib/scylla --config-path $L/config -o allow_other -o modules=subdir -o subdir=$L/data -f -s" \
        '# Started once mounted, so Scylla (After=) never opens the bare directory.' \
        "ExecStartPost=/bin/sh -c 'until findmnt -t fuse.lazyfs /var/lib/scylla >/dev/null; do sleep 0.1; done'" \
        'ExecStopPost=-/usr/bin/fusermount3 -uz /var/lib/scylla' '' \
        '[Install]' 'WantedBy=multi-user.target' \
        > /etc/systemd/system/lazyfs-scylla.service
    ln -sf /etc/systemd/system/lazyfs-scylla.service \
        /etc/systemd/system/multi-user.target.wants/lazyfs-scylla.service
    # lazyfs runs as root and creates every file as root (unprivileged FUSE
    # mounts fail in this container), and Scylla refuses files it does not
    # own: Scylla runs as root here, and never without the mount (BindsTo=:
    # it stops when lazyfs does).
    chown -R root:root "$L/data" /var/lib/scylla-socket
    mkdir -p /etc/systemd/system/scylla-server.service.d
    printf '%s\n' \
        '[Unit]' 'BindsTo=lazyfs-scylla.service' 'After=lazyfs-scylla.service' '' \
        '[Service]' 'User=root' \
        > /etc/systemd/system/scylla-server.service.d/lazyfs.conf
    grep -q '^commitlog_use_o_dsync:' "$YAML" || \
        printf '\ncommitlog_use_o_dsync: false\n' >> "$YAML"
    grep -q '^maintenance_socket:' "$YAML" || \
        printf '\nmaintenance_socket:\n' >> "$YAML"
    sed -i 's|^maintenance_socket:.*|maintenance_socket: /var/lib/scylla-socket/cql.m|' "$YAML"
fi

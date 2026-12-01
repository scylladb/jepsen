#!/bin/bash

# Configure Scylla for this node the way SCT configures its nodes: Jepsen with
# --no-install-scylla (scylla.sc.db) never writes scylla.yaml. Runs at every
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

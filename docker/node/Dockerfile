# A node: the Scylla base image plus this repository's boot scripts. Building it
# never changes the Scylla version; docker/bin/update-scylla does that.
FROM jepsen-scylla:current

# boot-debian-base runs these at every boot: ssh keys and the node list, then
# scylla.yaml (addresses, seeds, rack, the SC feature flag).
ADD setup-jepsen.sh /usr/local/preinit/03-setup-jepsen
ADD configure-scylla.sh /usr/local/preinit/04-configure-scylla
RUN chmod +x /usr/local/preinit/03-setup-jepsen /usr/local/preinit/04-configure-scylla

# A node: the Scylla base image plus this repository's boot scripts. Building it
# never changes the Scylla version; docker/bin/update-scylla does that.
FROM jepsen-scylla:current

# lazyfs, for JEPSEN_LAZYFS: the version jepsen.lazyfs builds, patched so a read
# stops at EOF (a block cached before a truncate kept its old length).
COPY lazyfs/read-to-eof.patch /tmp/
RUN apt-get -qy update && apt-get -qy install cmake fuse3 git libfuse3-dev && \
    git clone https://github.com/dsrhaslab/lazyfs.git /opt/jepsen/lazyfs && \
    cd /opt/jepsen/lazyfs && git checkout 0.3.0 && git apply /tmp/read-to-eof.patch && \
    (cd libs/libpcache && ./build.sh) && (cd lazyfs && ./build.sh) && \
    rm -rf /var/lib/apt/lists/*

# boot-debian-base runs these at every boot: ssh keys and the node list, then
# scylla.yaml (addresses, seeds, rack, the SC feature flag).
ADD setup-jepsen.sh /usr/local/preinit/03-setup-jepsen
ADD configure-scylla.sh /usr/local/preinit/04-configure-scylla
RUN chmod +x /usr/local/preinit/03-setup-jepsen /usr/local/preinit/04-configure-scylla

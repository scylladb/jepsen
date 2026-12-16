x-node:
  &default-node
  # Privileged, with the host's cgroups: the node runs systemd, and the faults
  # change iptables rules, the clock and sysctls inside it.
  privileged: true
  build: ./node
  env_file: ./secret/node.env
  # Set: the data directory on lazyfs (node/configure-scylla.sh), for --lazyfs.
  environment:
    - JEPSEN_LAZYFS=${JEPSEN_LAZYFS:-}
  secrets:
    - authorized_keys
  tty: true
  tmpfs:
    - /run:size=100M
    - /run/lock:size=100M
  cgroup: host
  volumes:
    - "/sys/fs/cgroup:/sys/fs/cgroup:rw"
    - "jepsen-shared:/var/jepsen/shared"
  networks:
    - jepsen
  stop_signal: SIGRTMIN+3
  healthcheck:
    test: [ 'CMD-SHELL', 'systemctl status sshd | grep "Active: active (running)"' ]
    interval: 1s
    timeout: 1s
    retries: 3
    start_period: 3s
  depends_on:
    setup:
      condition: service_completed_successfully

volumes:
  jepsen-shared:

secrets:
  authorized_keys:
    file: ./secret/authorized_keys

networks:
  jepsen:

services:
  setup:
    image: jgoerzen/debian-base-standard:bookworm
    container_name: jepsen-setup
    hostname: setup
    volumes:
      - "jepsen-shared:/var/jepsen/shared"
    entrypoint: [ 'rm', '-rf', '/var/jepsen/shared/nodes' ]
  control:
    container_name: jepsen-control
    hostname: control
    depends_on:
%%DEPS%%
    build: ./control
    env_file: ./secret/control.env
    ports:
      # `lein run serve`, the results browser. Local only.
      - "127.0.0.1::8080"
    networks:
      - jepsen
    volumes:
      - "jepsen-shared:/var/jepsen/shared"
      # This repository. Relative to docker/, so each git worktree mounts itself.
      - "..:/jepsen/scylla"
      # Maven cache on the host: it outlives `down -v`, so a fresh cluster does
      # not download the dependencies again (a failed download ends a test).
      - "./.m2:/root/.m2"
    stop_signal: SIGRTMIN+3
%%DBS%%

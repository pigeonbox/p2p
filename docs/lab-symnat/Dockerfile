# 对称 NAT 实验台镜像（p2p 直传复测用）
FROM debian:bookworm-slim
RUN apt-get -qq update && apt-get -qq install -y --no-install-recommends \
      iproute2 iptables iputils-ping procps ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /lab
COPY bin/ /lab/bin/
COPY setup-topology.sh trial.sh /lab/
RUN chmod +x /lab/setup-topology.sh /lab/trial.sh \
    && mkdir -p /lab/data /lab/out /lab/keys
CMD ["sleep", "infinity"]

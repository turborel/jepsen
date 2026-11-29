# A Jepsen DB node: Debian trixie with sshd, and the packages jepsen.os.debian,
# lazyfs, the clock nemesis and the network nemeses install, so a test's setup
# finds them there. Its turboreld is uploaded by the test.
FROM debian:trixie-20261104@sha256:9c6e381421d0f48d1b8133e573f33c185ee16cbf505eda9c4a8a4791b25ea8a6

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       apt-transport-https apt-utils build-essential bzip2 ca-certificates \
       cmake curl dirmngr faketime fuse3 g++ git iproute2 iptables \
       iputils-ping libfuse3-4 libfuse3-dev logrotate man-db \
       netcat-openbsd ntpsec-ntpdate openssh-server procps psmisc \
       rsyslog sudo tar tcpdump unzip vim wget \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /run/sshd /root/.ssh \
    && chmod 0700 /root/.ssh \
    && sed -i 's/^#\?PermitRootLogin .*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config \
    && sed -i 's/^#\?PasswordAuthentication .*/PasswordAuthentication no/' /etc/ssh/sshd_config \
    && sed -i 's/^#\?UsePAM .*/UsePAM no/' /etc/ssh/sshd_config

EXPOSE 22 7422 7423

# The control node's public key is mounted at /run/jepsen/authorized_keys.
CMD ["/bin/sh", "-c", "install -m 0600 /run/jepsen/authorized_keys /root/.ssh/authorized_keys && exec /usr/sbin/sshd -D -e"]

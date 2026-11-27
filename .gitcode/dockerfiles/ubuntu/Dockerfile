FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN rm -f /etc/apt/apt.conf.d/docker-clean \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        clang-format-15 \
        cmake-format \
        git \
        curl \
        wget \
        openjdk-8-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN clang-format-15 --version && cmake-format --version
WORKDIR /workspace
CMD ["/bin/bash"]
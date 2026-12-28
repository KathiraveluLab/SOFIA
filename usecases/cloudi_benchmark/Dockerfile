FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential autoconf automake libtool git curl ca-certificates \
    erlang erlang-dev libboost-system-dev libboost-thread-dev \
    libgmp-dev zlib1g-dev python3 rebar3 \
    && rm -rf /var/lib/apt/lists/*

# Install CloudI from official release source (Ubuntu/BEAM matched environment)
ARG CLOUDI_VERSION=2.0.7
WORKDIR /opt
RUN curl -fsSL "https://github.com/CloudI/CloudI/archive/refs/tags/v${CLOUDI_VERSION}.tar.gz" -o cloudi.tar.gz \
    && tar -xzf cloudi.tar.gz \
    && rm cloudi.tar.gz \
    && cd "CloudI-${CLOUDI_VERSION}/src" \
    && ./autogen.sh \
    && ./configure --prefix=/opt/cloudi \
       --disable-java-support \
       --disable-python-support \
       --disable-python-c-support \
       --disable-ruby-support \
       --disable-perl-support \
       --disable-php-support \
       --disable-javascript-support \
       --disable-c-support \
       --disable-cxx-support \
       --disable-go-support \
       --disable-haskell-support \
       --disable-ocaml-support \
       --disable-rust-support \
    && make -j"$(nproc)" \
    && make install

ENV PATH="/opt/cloudi/bin:${PATH}"
WORKDIR /workspace
CMD ["/bin/bash"]

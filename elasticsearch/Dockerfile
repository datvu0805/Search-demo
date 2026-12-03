# Elasticsearch + plugin Vietnamese Analysis (CocCoc tokenizer) + native JNI lib tự build.
# - Plugin bắt đúng version ES nên pin cả hai ở 8.7.0.
# - Plugin zip KHÔNG kèm .so: build từ coccoc-tokenizer (commit cùng thời plugin v8.7.0)
#   trên Ubuntu 20.04 để khớp glibc 2.31 của image ES.
FROM ubuntu:20.04 AS builder
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    git cmake g++ make openjdk-17-jdk-headless ca-certificates \
 && rm -rf /var/lib/apt/lists/*
RUN git clone https://github.com/coccoc/coccoc-tokenizer.git /src \
 && cd /src && git checkout 04cea4f6ca4aeb91c29c0f6110b5906c120b1830 \
 && mkdir build && cd build \
 && cmake -DBUILD_JAVA=1 -DCMAKE_INSTALL_PREFIX=/opt/coccoc .. \
 && make -j$(nproc) && make install

FROM docker.elastic.co/elasticsearch/elasticsearch:8.7.0
USER root
RUN bin/elasticsearch-plugin install --batch \
  https://github.com/duydo/elasticsearch-analysis-vietnamese/releases/download/v8.7.0/elasticsearch-analysis-vietnamese-8.7.0.zip
# JNI lib cho plugin (java.library.path của ES có /usr/lib).
COPY --from=builder /opt/coccoc/lib/libcoccoc_tokenizer_jni.so /usr/lib/
# Dict bien dich san cho tokenizer (native lib doc mac dinh o day).
COPY --from=builder /opt/coccoc/share/tokenizer /usr/local/share/tokenizer
USER elasticsearch

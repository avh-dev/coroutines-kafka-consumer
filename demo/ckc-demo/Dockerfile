FROM eclipse-temurin:21-jre
ARG CKC_SYSTEM_PACKAGES=tcpdump
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ${CKC_SYSTEM_PACKAGES} \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY build/install/ckc-demo/ /app/
EXPOSE 8080
ENTRYPOINT ["/app/bin/ckc-demo"]

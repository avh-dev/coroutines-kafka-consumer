FROM docker.io/apache/kafka:4.3.1 AS kafka

FROM --platform=$BUILDPLATFORM docker.io/eclipse-temurin:25-jdk AS prewarm-builder
COPY --from=kafka /opt/kafka/libs/ /opt/kafka/libs/
COPY src/ /src/
RUN mkdir -p /classes /runtime \
    && javac --release 17 -cp '/opt/kafka/libs/*' -d /classes /src/PrewarmBroker.java

FROM kafka

COPY --chown=appuser:appuser --chmod=0755 scripts/ /opt/ckc-warmup-kafka/bin/
COPY --chown=appuser:appuser cli/ /opt/ckc-warmup-kafka/cli/
COPY --chown=appuser:appuser --from=prewarm-builder /classes/ /opt/ckc-warmup-kafka/classes/
COPY --chown=appuser:appuser --from=prewarm-builder /runtime/ /var/run/ckc-warmup-kafka/

USER appuser
ENTRYPOINT ["/opt/ckc-warmup-kafka/bin/run.sh"]
CMD ["/etc/kafka/docker/run"]

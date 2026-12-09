# BiglyBT, headless, for the public swarm gate (docker-compose.swarm.yml).
#
# Built from the BiglyBT source at the release tag below with the Maven
# wrapper the source carries. The build fetches from:
#   github.com, codeload.github.com   the source archive of the tag
#   repo.maven.apache.org             Maven itself (the wrapper) and the
#                                     build's plugins and dependencies
#   lislei.github.io                  the SWT artifacts the pom names
# The runtime image fetches nothing. The two base images are pinned by digest
# before the image is first built: replace each DIGEST-PLACEHOLDER.
#
# BiglyBT starts with its telnet UI only (com.biglybt.ui.Main --ui telnet),
# reading biglybt.config from azureus.config.path, which the gate writes
# before the container starts and mounts at /biglybt.

ARG BIGLYBT_BUILD_IMAGE=docker.io/library/eclipse-temurin:17-jdk@sha256:DIGEST-PLACEHOLDER
ARG BIGLYBT_RUNTIME_IMAGE=docker.io/library/eclipse-temurin:17-jre@sha256:DIGEST-PLACEHOLDER

FROM ${BIGLYBT_BUILD_IMAGE} AS build
ARG BIGLYBT_TAG=v4.2.0.0
ADD https://github.com/BiglySoftware/BiglyBT/archive/refs/tags/${BIGLYBT_TAG}.tar.gz /src.tar.gz
WORKDIR /src
RUN tar -xzf /src.tar.gz --strip-components=1 \
 && chmod +x mvnw \
 && ./mvnw -B -q -DskipTests package \
 && ./mvnw -B -q -pl uis dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/out/lib \
 && cp core/target/*.jar uis/target/*.jar /out/lib/

FROM ${BIGLYBT_RUNTIME_IMAGE}
COPY --from=build /out/lib /opt/biglybt/lib
RUN mkdir -p /biglybt /downloads
EXPOSE 6881 6881/udp
HEALTHCHECK --interval=2s --timeout=2s --retries=60 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/57006"]
ENTRYPOINT ["java", "-Djava.awt.headless=true", "-Dazureus.config.path=/biglybt", "-Dazureus.install.path=/opt/biglybt", "-cp", "/opt/biglybt/lib/*", "com.biglybt.ui.Main", "--ui", "telnet"]

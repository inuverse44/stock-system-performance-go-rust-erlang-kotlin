FROM gradle:8.14.3-jdk21@sha256:21bd311ed01360c189b8870c6b6e988199ff10f72d445d02fb39d3cff9da91d7 AS build
WORKDIR /src
COPY kotlin/ kotlin/
WORKDIR /src/kotlin
RUN gradle jar --no-daemon

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
COPY --from=build /src/kotlin/build/libs/stock-proto-kotlin.jar /stock.jar
ENV STOCK_JVM_OPTS=-Xmx13g
ENTRYPOINT ["sh", "-c", "exec java $STOCK_JVM_OPTS -jar /stock.jar \"$@\"", "stock"]

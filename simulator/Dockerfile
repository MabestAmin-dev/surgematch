FROM gradle:8.9-jdk17-alpine AS build
WORKDIR /app
COPY build.gradle .
COPY src ./src
RUN gradle installDist

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=build /app/build/install/simulator /app
ENTRYPOINT ["/app/bin/simulator"]
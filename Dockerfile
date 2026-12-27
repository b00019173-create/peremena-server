FROM eclipse-temurin:17-jdk-alpine AS build
WORKDIR /src
COPY *.java ./
RUN javac -encoding UTF-8 -d /out *.java

FROM eclipse-temurin:17-jre-alpine
COPY --from=build /out /app
CMD ["java", "-Xmx300m", "-Xss512k", "-Dfile.encoding=UTF-8", "-cp", "/app", "tj.peremena.app.Relay"]

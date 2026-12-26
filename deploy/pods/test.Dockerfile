# The two copies test's own program and the command line client, both as tests build them. Only two-copies.sh
# uses this image. The server's image is the Dockerfile in the top folder.
FROM rust:1-trixie AS build
WORKDIR /src
COPY . .
# Cargo has to say where it put the test program: since 1.100 that is no fixed folder any more.
RUN cargo test --locked -p silicon-stream-cli --test two-copies --no-run \
      --message-format=json-render-diagnostics >/tmp/built \
 && mkdir /out \
 && cp "$(sed -n 's/.*"name":"two-copies".*"executable":"\([^"]*\)".*/\1/p' /tmp/built)" /out/two-copies \
 && cp target/debug/silicon-stream /out/

FROM debian:13-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT ["two-copies"]

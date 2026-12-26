# The two copies test's own program and the command line client, both as tests build them. Only two-copies.sh
# uses this image. The server's image is the Dockerfile in the top folder.
FROM rust:1.98-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo test --locked -p silicon-stream-cli --test two-copies --no-run \
 && mkdir /out \
 && find target/debug/deps -maxdepth 1 -name 'two_copies-*' -type f -perm -u+x -exec cp {} /out/two-copies \; \
 && cp target/debug/silicon-stream /out/

FROM debian:12-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT ["two-copies"]

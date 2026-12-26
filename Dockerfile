# The Silicon Stream server for a pod: one program on a small ARM Linux base, without a shell or
# build tools. deploy/pods/README.md says how to run it. The website is not here: it is on Vercel.
#
#   docker build -t stream-server .

# The newest stable Rust. Both images here have to be the same Debian: a program built on 13 does not start on 12.
FROM rust:1-trixie AS build
WORKDIR /src
# .dockerignore lets only the Rust code and docs/ in. The server serves three of those documents.
COPY . .
RUN cargo build --release --locked -p silicon-stream-server --bin stream-server \
 && install -D target/release/stream-server /out/server

# Runs as user 65532, not as administrator. It has the usual public certificate authorities.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /out/server /server
# Every pod listens on 8080. QUIC is UDP and needs its own port.
ENV STREAM_HTTP_ADDR=0.0.0.0:8080 STREAM_QUIC_ADDR=0.0.0.0:8781
EXPOSE 8080/tcp 8781/udp
ENTRYPOINT ["/server"]

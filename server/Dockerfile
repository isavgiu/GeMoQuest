# Build: cd server && cargo build --release && docker build -t moq-game-bench .
# Un container per processo: ws-server (A), moq-relay-aoi (B), moq-relay (C), gen.
# game-bots è incluso per la scheda Gioco, avviabile separatamente.
FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY target/release/ws-server target/release/gen target/release/moq-relay-aoi target/release/moq-relay target/release/game-bots /usr/local/bin/

# One image for all three binaries (PLAN.md 6.4).
#
# The chaos harness starts workers as its own child processes, so the `rivet`
# binary has to live in the same image as `chaos`. Building them together also
# means a run can never mix a new harness with an old worker.
#
# `ponytail:` no dependency-layer cache, so every source change rebuilds the
# whole workspace. Add a cargo-chef stage if the loop gets tiresome.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
# `sqlx::query_as` is checked at runtime, so this needs no DATABASE_URL and no
# checked-in .sqlx cache. That is the reason for the rule in CLAUDE.md.
RUN cargo build --release --workspace

# The same Debian release as the builder, so the glibc the binaries were linked
# against is the glibc that is here.
FROM debian:bookworm-slim
COPY --from=build /src/target/release/rivet /usr/local/bin/rivet
COPY --from=build /src/target/release/effect-svc /usr/local/bin/effect-svc
COPY --from=build /src/target/release/chaos /usr/local/bin/chaos
CMD ["chaos"]

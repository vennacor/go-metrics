FROM golang:1.26-bookworm AS build

WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go -C demo build -trimpath -o /usr/local/bin/worker ./worker

FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/worker /usr/local/bin/worker
CMD ["worker"]

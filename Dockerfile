FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /relay ./cmd/relay && mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /relay /relay
# A volume mounted here takes over this ownership, so the relay can write its journal.
COPY --from=build --chown=65532:65532 /data /data
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/relay"]

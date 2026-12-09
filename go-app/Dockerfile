ARG GO_IMAGE=golang:1.25-bookworm
ARG MQ_IMAGE=icr.io/ibm-messaging/mq:latest

FROM ${GO_IMAGE} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY cmd/ ./cmd/
RUN CGO_ENABLED=0 go build -trimpath -o /out/mq-worker . && \
    CGO_ENABLED=0 go build -trimpath -o /out/mq-telemetry ./cmd/mq-telemetry

FROM ${MQ_IMAGE} AS broker
COPY --from=build /out/mq-telemetry /usr/local/bin/mq-telemetry
COPY --chmod=755 mq-entrypoint.sh /usr/local/bin/mq-entrypoint
ENTRYPOINT ["/usr/local/bin/mq-entrypoint"]

FROM gcr.io/distroless/static-debian12:nonroot AS app
WORKDIR /app
COPY --from=build /out/mq-worker /usr/local/bin/mq-worker
COPY indian_pharmaceutical_products_clean.csv ./
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/mq-worker"]

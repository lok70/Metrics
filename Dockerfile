FROM golang:1.23 AS builder

WORKDIR /src

COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/metricsd ./cmd/metricsd
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/loadgen ./cmd/loadgen

FROM gcr.io/distroless/static-debian12

WORKDIR /
COPY --from=builder /out/metricsd /metricsd
COPY --from=builder /out/loadgen /loadgen

EXPOSE 9000 9100
USER nonroot:nonroot

ENTRYPOINT ["/metricsd"]

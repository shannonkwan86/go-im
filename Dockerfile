FROM golang:1.26.11-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY config ./config
COPY internal ./internal
RUN CGO_ENABLED=0 go build -buildvcs=false -o /go-im ./cmd/server

FROM alpine:3.23
WORKDIR /app
COPY --from=build /go-im .
COPY web/index.html ./web/index.html
USER 65532:65532
ENTRYPOINT ["./go-im"]

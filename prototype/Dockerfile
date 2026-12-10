# syntax=docker/dockerfile:1

FROM golang:1.25.4-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG TARGETOS
ARG TARGETARCH

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/node ./cmd/node && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/stale-invoke ./cmd/stale-invoke

FROM scratch

COPY --from=build /out/ /bin/

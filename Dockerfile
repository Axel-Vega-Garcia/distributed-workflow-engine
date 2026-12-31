FROM golang:1.25.8-alpine3.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /service ./cmd/$SERVICE

FROM alpine:3.23.3
COPY --from=build /service /usr/local/bin/service
USER 65532:65532
ENV DWE_CONTAINER=1
ENTRYPOINT ["/usr/local/bin/service"]

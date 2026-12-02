FROM golang:1.24.9-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /service ./cmd/${SERVICE}

FROM alpine:3.22
RUN mkdir -p /logs
COPY --from=build /service /usr/local/bin/service
ENTRYPOINT ["/usr/local/bin/service"]

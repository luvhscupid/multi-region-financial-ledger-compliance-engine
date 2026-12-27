FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /ledger ./cmd/ledger

FROM alpine:3.22 AS app
RUN adduser -D ledger
USER ledger
COPY --from=build /ledger /usr/local/bin/ledger
ENTRYPOINT ["ledger"]

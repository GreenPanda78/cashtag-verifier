FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY *.go schema.sql ./
RUN CGO_ENABLED=0 go build -trimpath -o /verifier .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /verifier /verifier
USER 65532:65532
ENTRYPOINT ["/verifier"]

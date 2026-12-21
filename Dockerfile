FROM golang:1.26.4 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY cluster cluster
COPY cmd/server cmd/server
RUN CGO_ENABLED=0 go build -trimpath -o /server ./cmd/server
FROM scratch
COPY --from=build /server /server
USER 65532
ENTRYPOINT ["/server"]

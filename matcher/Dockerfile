# syntax=docker/dockerfile:1
FROM golang:1.22 as build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/matcher ./cmd/matcher

FROM gcr.io/distroless/base-debian12
WORKDIR /app
COPY --from=build /out/matcher /app/matcher
EXPOSE 8080 2112
ENTRYPOINT ["/app/matcher"]
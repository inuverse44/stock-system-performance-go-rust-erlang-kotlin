FROM golang:1.24.7 AS build
WORKDIR /src
COPY go/ go/
WORKDIR /src/go
RUN CGO_ENABLED=0 go build -trimpath -o /out/stock ./cmd/stock

FROM scratch
COPY --from=build /out/stock /stock
ENTRYPOINT ["/stock"]

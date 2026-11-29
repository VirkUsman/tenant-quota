FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/quotad ./cmd/quotad \
 && CGO_ENABLED=0 go build -trimpath -o /out/loadgen ./cmd/loadgen

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/quotad /out/loadgen /
COPY quota.yaml /etc/quota/quota.yaml
ENV QUOTA_CONFIG=/etc/quota/quota.yaml
EXPOSE 9090 9091
ENTRYPOINT ["/quotad"]

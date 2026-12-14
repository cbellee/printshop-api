FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /printshop ./cmd/printshop

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /printshop /printshop
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/printshop"]

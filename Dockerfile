FROM node:22-alpine AS ui
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web ./
RUN npm run build

FROM golang:1.27.3-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY lexicon ./lexicon
COPY --from=ui /web/dist ./internal/httpapi/ui
RUN CGO_ENABLED=0 go test ./... && CGO_ENABLED=0 go build -trimpath -o /labelview ./cmd/labelview
RUN mkdir /data && chown 65532:65532 /data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build --chown=65532:65532 /data /data
COPY --from=build /labelview /labelview
USER 65532:65532
ENV LABELVIEW_DB=/data/labelview.db
EXPOSE 8080
ENTRYPOINT ["/labelview"]

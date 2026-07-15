# --------------------------------------------------------------
# Stage 1: Setup build environment 
# --------------------------------------------------------------
FROM golang:1.26-alpine3.24 AS base 

# Install build dependencies
RUN apk add --no-cache git ca-certificates

WORKDIR /app

# Cache dependencies
COPY go.mod go.sum ./ 
RUN go mod download

# --------------------------------------------------------------
# Stage 2: Setup development environment
# --------------------------------------------------------------
FROM base AS dev
RUN go install github.com/air-verse/air@latest
CMD ["air"]

# --------------------------------------------------------------
# Stage 3: Build server
# --------------------------------------------------------------
FROM base AS builder
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/server .

# --------------------------------------------------------------
# Stage 4: Production image 
# --------------------------------------------------------------
FROM alpine:3.24 AS production 

RUN adduser -D app
USER app

WORKDIR /app

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /app/server /app/server 

ENV PORT=8080
EXPOSE ${PORT}

ENTRYPOINT [ "/app/server" ]


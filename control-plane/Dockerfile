FROM golang:1.23-alpine

# Install build tools for SQLite (CGO)
RUN apk add --no-cache gcc musl-dev

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Enable CGO for SQLite
ENV CGO_ENABLED=1
RUN go build -o main .

CMD ["./main"]
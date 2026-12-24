FROM golang:1.27.5-alpine AS builder

# Install the tools that download and unpack the UI. Without curl the download
# falls back to wget, which does not retry.
RUN apk add --no-cache curl unzip

# Set the working directory
WORKDIR /app

# Install gcc and other build dependencies
RUN apk add --no-cache gcc musl-dev

# Copy go.mod and go.sum to the working directory
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Download the UI, before the source so that a code change does not repeat it
COPY ui/version.env ui/download.sh ./ui/
RUN sh ui/download.sh

# Copy source code
COPY . .

# Build the executable
ENV CGO_ENABLED=1
# The package, not the one file: cmd/sync is main.go plus supervisor.go, and
# naming the file builds only that file — "undefined: runSyncTasks" at image
# build time while `go build ./...` passes locally.
RUN go build -o sync ./cmd/sync

# Use a smaller base image to run the application
FROM alpine:latest

# Install runtime dependencies including MongoDB tools, MySQL tools and Google Cloud SDK
RUN apk update && apk add --no-cache \
    tzdata \
    sqlite \
    mongodb-tools \
    mysql-client \
    python3 \
    py3-pip \
    curl \
    bash \
    zip

# Install Google Cloud SDK for gsutil command
RUN curl https://sdk.cloud.google.com | bash
ENV PATH $PATH:/root/google-cloud-sdk/bin

ENV TZ=Asia/Tokyo

# Set the working directory
WORKDIR /app

# Copy the executable
COPY --from=builder /app/sync .

# The control database is created by the program on first start, not shipped in
# the image. It used to be copied in from the repository, which meant every
# image carried one published admin password and whoever had committed the file
# last also shipped their sync tasks. /mnt/state is where a volume belongs: the
# directory has to survive a restart or the tasks are gone with it.
RUN mkdir -p /mnt/state

ENV SYNC_DB_PATH=/mnt/state/sync.db

# Copy the UI files
COPY --from=builder /app/ui/dist /app/ui/dist

# Copy the cloudbuild.sh script for Slack notifications
COPY cloudbuild.sh /app/cloudbuild.sh
RUN chmod +x /app/cloudbuild.sh

# Copy and setup the startup script
COPY start.sh /app/start.sh
RUN chmod +x /app/start.sh

# Run the startup script
ENTRYPOINT ["/app/start.sh"]

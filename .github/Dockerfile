# syntax=docker/dockerfile:1.3

# This is a buildx compatible Dockerfile. Documentation can be found
# https://github.com/moby/buildkit/blob/master/frontend/dockerfile/docs/syntax.md

# This Dockerfile uses a base golang image with our pinned golang version
# See https://github.com/mailgun/dockerworld/images for current pinned version

# This creates an cached layer of our dependencies for subsequent builds to use
FROM golang:1.27-alpine AS deps
WORKDIR /go/src
RUN --mount=type=bind,target=/go/src,rw go mod download


# Build cmds
FROM deps as build
RUN --mount=type=bind,target=/go/src,rw \
    go version && \
    CGO_ENABLED=0 go install -a -v ./...

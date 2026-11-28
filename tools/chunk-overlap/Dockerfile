# Build: docker build -t chunkoverlap .
# One pair:  docker run --rm chunkoverlap -a IMAGE_A -b IMAGE_B
# All pairs: docker run --rm -v "$PWD/results:/work/results" --entrypoint /work/run.sh chunkoverlap
# Table:     docker run --rm -v "$PWD/results:/work/results" --entrypoint python3 chunkoverlap summarize.py results
FROM golang:1.24-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /chunkoverlap .

FROM python:3.12-slim-bookworm
COPY --from=build /chunkoverlap /usr/local/bin/chunkoverlap
WORKDIR /work
COPY pairs.txt run.sh summarize.py ./
ENTRYPOINT ["chunkoverlap"]

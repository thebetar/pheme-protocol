BINARY_NAME=pheme-protocol
MAIN_PKG=./cmd/pheme-protocol
PORT=:8080

.PHONY: all build clean receive send

all: build

build:
	go build -o $(BINARY_NAME) $(MAIN_PKG)

clean:
	rm -f $(BINARY_NAME)

receive: build
	./$(BINARY_NAME) receive $(PORT)

send: build
	./$(BINARY_NAME) send $(PORT)

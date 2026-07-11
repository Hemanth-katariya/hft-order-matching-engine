CXX      ?= g++
CXXFLAGS ?= -std=c++20 -O3 -march=native -Wall -Wextra -Iinclude -pthread
LDFLAGS  ?= -pthread

.PHONY: all clean test bench corebench gateway

all: bench corebench test gateway

bench: build/matching_bench

corebench: build/core_bench

gateway: build/gateway_server build/tcp_client

test: build/test_matching
	./build/test_matching

build/matching_bench: src/main.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) src/main.cpp -o $@ $(LDFLAGS)

build/core_bench: src/core_bench.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) src/core_bench.cpp -o $@ $(LDFLAGS)

build/gateway_server: src/gateway_server.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) src/gateway_server.cpp -o $@ $(LDFLAGS)

build/tcp_client: src/tcp_client.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) src/tcp_client.cpp -o $@ $(LDFLAGS)

build/test_matching: tests/test_matching.cpp include/*.hpp | build
	$(CXX) $(CXXFLAGS) tests/test_matching.cpp -o $@ $(LDFLAGS)

build:
	mkdir -p build

clean:
	rm -rf build

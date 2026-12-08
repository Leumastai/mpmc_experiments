CXX ?= g++
CXXFLAGS ?= -std=c++20 -O3 -march=native -Wall -Wextra -pthread -Iinclude
TSAN_FLAGS ?= -std=c++20 -fsanitize=thread -g -pthread -Iinclude

SRC_CORE = src/telemetry/generator.cpp src/benchmark/affinity.cpp

.PHONY: all test bench plot clean

all: bench

test:
	@echo "=== [1/4] Running SPSC Ring Tests ==="
	@$(CXX) $(CXXFLAGS) tests/test_spsc.cpp -o test_spsc && ./test_spsc && rm -f test_spsc
	@echo "=== [2/4] Running MPMC Lock-Free Tests ==="
	@$(CXX) $(CXXFLAGS) tests/test_mpmc_ring.cpp -o test_mpmc_ring && ./test_mpmc_ring && rm -f test_mpmc_ring
	@echo "=== [3/4] Running MPMC Lock-Based Tests ==="
	@$(CXX) $(CXXFLAGS) tests/test_mpmc_lb.cpp -o test_mpmc_lb && ./test_mpmc_lb && rm -f test_mpmc_lb
	@echo "=== [4/4] Running Telemetry Generator Tests ==="
	@$(CXX) $(CXXFLAGS) $(SRC_CORE) tests/test_generator.cpp -o test_gen && ./test_gen && rm -f test_gen
	@echo ">>> ALL UNIT TESTS PASSED <<<"

test-tsan:
	@echo "=== Running all tests under ThreadSanitizer ==="
	@$(CXX) $(TSAN_FLAGS) tests/test_spsc.cpp -o test_spsc_tsan && ./test_spsc_tsan && rm -f test_spsc_tsan
	@$(CXX) $(TSAN_FLAGS) tests/test_mpmc_ring.cpp -o test_mpmc_ring_tsan && ./test_mpmc_ring_tsan && rm -f test_mpmc_ring_tsan
	@$(CXX) $(TSAN_FLAGS) tests/test_mpmc_lb.cpp -o test_mpmc_lb_tsan && ./test_mpmc_lb_tsan && rm -f test_mpmc_lb_tsan
	@echo ">>> ALL THREADSANITIZER TESTS PASSED ZERO RACES <<<"

run_benchmarks: benchmarks/run_benchmarks.cpp $(SRC_CORE)
	@mkdir -p build
	$(CXX) $(CXXFLAGS) $(SRC_CORE) benchmarks/run_benchmarks.cpp -o build/run_benchmarks

bench: run_benchmarks
	@mkdir -p results
	./build/run_benchmarks

plot:
	@python3 scripts/plot_results.py

clean:
	rm -f run_benchmarks test_spsc test_mpmc_ring test_mpmc_lb test_gen test_*_tsan
	rm -f results/*.csv results/*.json results/*.png

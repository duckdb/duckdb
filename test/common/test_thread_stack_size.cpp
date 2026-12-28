#include "catch.hpp"

#include <array>
#include <thread>

// musl and 64-bit Windows link with an 8 MiB stack reserve, which default-sized threads must inherit
TEST_CASE("Check that 7MB can be allocated on the stack of a default-sized thread", "[thread_stack_size]") {
#if !defined(__MUSL_ENABLED__) && !defined(_WIN64)
	return;
#endif

	std::thread th([] {
		std::array<char, 7 * (1 << 20)> arr;
		volatile char *ptr = arr.data();

		for (size_t i = 0; i < arr.size(); i += (1 << 10)) {
			ptr[i] = 42;
		}
	});

	th.join();
}

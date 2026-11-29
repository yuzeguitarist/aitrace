#include <stdlib.h>
#include <string.h>
#include <stdint.h>

void aitrace_make_malloc_leak(size_t size, unsigned char seed) {
    unsigned char *ptr = malloc(size);
    if (ptr != NULL) {
        ptr[0] = seed;
        ptr[size - 1] = (unsigned char)(seed + 1);
    }
}

void aitrace_scrub_stack(void) {
    unsigned char bytes[16384];
    memset(bytes, 0, sizeof(bytes));
    __asm volatile("" :: "r"(bytes) : "memory");
}

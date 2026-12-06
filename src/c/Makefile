# The C sender (sp_sender.h): a C program writes a stream and sends its
# rows. It is built from its one source file and three of the cores'.
#
#   make          the example program, sender_example_bin
#   make san      the example program under AddressSanitizer + UBSan
#   make tsan     the example program under ThreadSanitizer
#
# The tests (tests/c_sender/run_tests.py) build and run these.
CC ?= cc
CORE = ../core
CFLAGS ?= -std=c11 -O2 -g -Wall -Wextra
# C11 alone hides POSIX on glibc (as in src/core/Makefile)
ifeq ($(shell uname -s),Linux)
CFLAGS += -D_POSIX_C_SOURCE=200809L
endif
SOURCES = sender_example.c sp_sender.c $(CORE)/arrow_ring.c $(CORE)/sp.c $(CORE)/pqc.c
HEADERS = sp_sender.h $(CORE)/arrow_ring.h $(CORE)/sp.h $(CORE)/pqc.h $(CORE)/report.h
OUT ?= .

all: $(OUT)/sender_example_bin

$(OUT)/sender_example_bin: $(SOURCES) $(HEADERS)
	$(CC) $(CFLAGS) -I$(CORE) -o $@ $(SOURCES) -lm -lpthread

san: $(SOURCES) $(HEADERS)
	$(CC) $(CFLAGS) -O1 -fsanitize=address,undefined -fno-omit-frame-pointer \
		-I$(CORE) -o $(OUT)/sender_example_san_bin $(SOURCES) -lm -lpthread

tsan: $(SOURCES) $(HEADERS)
	$(CC) $(CFLAGS) -O1 -fsanitize=thread -I$(CORE) \
		-o $(OUT)/sender_example_tsan_bin $(SOURCES) -lm -lpthread

clean:
	rm -f $(OUT)/sender_example_bin $(OUT)/sender_example_san_bin \
		$(OUT)/sender_example_tsan_bin

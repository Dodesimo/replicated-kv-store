CXX ?= c++
CXXFLAGS ?= -O2 -g
# SAN=thread or SAN=address,undefined builds an instrumented copy in its own folder.
SAN ?=
comma := ,
B := build$(if $(SAN),/$(subst $(comma),-,$(SAN)))
FLAGS := -std=c++20 -Wall -Wextra -Wno-missing-field-initializers -pthread -MMD -MP -I$(B) -isystem third_party $(if $(SAN),-fsanitize=$(SAN) -fno-sanitize-recover=all)
LIB := $(B)/log.o $(B)/json.o $(B)/http.o $(B)/node.o

.PHONY: all test sanitize run clean
all: $(B)/kvnode

$(B)/kvnode: $(LIB) $(B)/main.o
	$(CXX) $(FLAGS) $(CXXFLAGS) $^ -o $@
$(B)/tests: $(LIB) $(B)/tests.o
	$(CXX) $(FLAGS) $(CXXFLAGS) $^ -o $@
$(B)/%.o: src/%.cpp | $(B)
	$(CXX) $(FLAGS) $(CXXFLAGS) -c $< -o $@
$(B)/tests.o: tests/tests.cpp | $(B)
	$(CXX) $(FLAGS) $(CXXFLAGS) -Isrc -c $< -o $@
# The page is compiled into the binary as a raw string.
$(B)/ui.inc: ui/index.html | $(B)
	{ printf 'R"HTMLPAGE('; cat $<; printf ')HTMLPAGE"\n'; } > $@
$(B)/node.o: $(B)/ui.inc
$(B):
	mkdir -p $@

test: $(B)/tests $(B)/kvnode
	$(B)/tests
	tests/crash_test.sh $(B)/kvnode
sanitize:
	$(MAKE) SAN=thread build/thread/tests && build/thread/tests
	$(MAKE) SAN=address,undefined build/address-undefined/tests && build/address-undefined/tests
run: all
	scripts/run.sh
clean:
	rm -rf build
-include $(wildcard $(B)/*.d)

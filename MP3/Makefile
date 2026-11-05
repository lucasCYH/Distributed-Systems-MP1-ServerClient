.PHONY: all test clean

CXX      ?= g++
CXXFLAGS = -Wall -Wextra -g -std=c++17 -pthread -Iinclude

SRCDIR  = src
INCDIR  = include
# TESTDIR = tests
BINDIR  = bin
LOGDIR  = logs

BINS = $(BINDIR)/mp2 
# $(BINDIR)/test_node $(BINDIR)/test_gossip
OBJS = $(BINDIR)/node.o $(BINDIR)/gossip.o $(BINDIR)/machine.o $(BINDIR)/storage.o $(BINDIR)/kv_protocol.o $(BINDIR)/kv_server.o $(BINDIR)/kv_coordinator.o


all: $(BINS)
	@mkdir -p bins
	@rm -f bins/mp2 bins/main
	@cp -f $(BINDIR)/mp2 bins/mp2 2>/dev/null || true
	@cp -f $(BINDIR)/mp2 bins/main 2>/dev/null || true

$(BINDIR) $(LOGDIR):
	mkdir -p $@

$(BINDIR)/machine.o: $(SRCDIR)/machine.cpp $(INCDIR)/machine.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/machine.cpp -o $@

$(BINDIR)/node.o: $(SRCDIR)/node.cpp $(INCDIR)/node.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/node.cpp -o $@

$(BINDIR)/gossip.o: $(SRCDIR)/gossip.cpp $(INCDIR)/gossip.hpp $(INCDIR)/node.hpp $(INCDIR)/logger.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/gossip.cpp -o $@

$(BINDIR)/mp2: main.cpp $(OBJS) | $(BINDIR)
	$(CXX) $(CXXFLAGS) main.cpp $(OBJS) -o $@

$(BINDIR)/storage.o: $(SRCDIR)/storage.cpp $(INCDIR)/storage.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/storage.cpp -o $@

$(BINDIR)/kv_protocol.o: $(SRCDIR)/kv_protocol.cpp $(INCDIR)/kv_protocol.hpp $(INCDIR)/storage.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/kv_protocol.cpp -o $@

$(BINDIR)/kv_server.o: $(SRCDIR)/kv_server.cpp $(INCDIR)/kv_server.hpp $(INCDIR)/kv_protocol.hpp $(INCDIR)/storage.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/kv_server.cpp -o $@

$(BINDIR)/kv_coordinator.o: $(SRCDIR)/kv_coordinator.cpp $(INCDIR)/kv_coordinator.hpp $(INCDIR)/kv_protocol.hpp $(INCDIR)/node.hpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) -c $(SRCDIR)/kv_coordinator.cpp -o $@

# $(BINDIR)/test_node: $(TESTDIR)/test_node.cpp $(BINDIR)/node.o | $(BINDIR)
# 	$(CXX) $(CXXFLAGS) $< $(BINDIR)/node.o -o $@

# $(BINDIR)/test_gossip: $(TESTDIR)/test_gossip.cpp $(OBJS) | $(BINDIR)
# 	$(CXX) $(CXXFLAGS) $< $(OBJS) -o $@

# test: $(BINS) | $(LOGDIR)
# 	@echo "================ RUNNING NODE TESTS ================"
# 	./$(BINDIR)/test_node
# 	@echo "=============== RUNNING GOSSIP TESTS ==============="
# 	./$(BINDIR)/test_gossip

$(BINDIR)/test_step5_strong: tests/test_step5_strong.cpp $(OBJS) | $(BINDIR)
	$(CXX) $(CXXFLAGS) $< $(OBJS) -o $@

test_cli: $(BINDIR)/mp2
	python3 tests/test_main_cli.py

test_demo: $(BINDIR)/mp2
	python3 tests/test_demo_flow.py

test_strong: $(BINDIR)/test_step5_strong
	(cd .. && ./MP3/bin/test_step5_strong)

$(BINDIR)/test_step5_rr: tests/test_step5_rr.cpp $(OBJS) | $(BINDIR)
	$(CXX) $(CXXFLAGS) $< $(OBJS) -o $@

test_rr: $(BINDIR)/test_step5_rr
	(cd .. && ./MP3/bin/test_step5_rr)

$(BINDIR)/test_step5_eventual: tests/test_step5_eventual.cpp $(OBJS) | $(BINDIR)
	$(CXX) $(CXXFLAGS) $< $(OBJS) -o $@

test_eventual: $(BINDIR)/test_step5_eventual
	(cd .. && ./MP3/bin/test_step5_eventual)

clean:
	rm -rf $(BINDIR) bins $(LOGDIR) machine.*.log

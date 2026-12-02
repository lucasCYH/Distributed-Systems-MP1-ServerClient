# MP3 Makefile
CXX      ?= g++
CXXFLAGS := -std=c++17 -Wall -Wextra -g -O2 -pthread -Iinclude -MMD -MP
LDFLAGS  := -pthread

SRCDIR := src
BINDIR := bin
OBJDIR := $(BINDIR)/obj

SRCS := $(wildcard $(SRCDIR)/*.cpp)
LIB_OBJS := $(patsubst $(SRCDIR)/%.cpp,$(OBJDIR)/%.o,$(SRCS))
MAIN_OBJS := $(OBJDIR)/main.o $(OBJDIR)/agent_main.o $(OBJDIR)/leader_main.o $(OBJDIR)/worker_main.o $(OBJDIR)/source_main.o
OBJS := $(LIB_OBJS) $(MAIN_OBJS)
DEPS := $(OBJS:.o=.d)

TARGET := $(BINDIR)/mp3
AGENT_BIN := $(BINDIR)/rs_agent
LEADER_BIN := $(BINDIR)/rs_leader
WORKER_BIN := $(BINDIR)/rs_worker
SOURCE_BIN := $(BINDIR)/rs_source
OP_IDENTITY_BIN := $(BINDIR)/op_identity
OP_FILTER_BIN := $(BINDIR)/op_filter
OP_AGGREGATE_BIN := $(BINDIR)/op_aggregate
OP_TRANSFORM_BIN := $(BINDIR)/op_transform

.PHONY: all clean run

all: $(TARGET) $(AGENT_BIN) $(LEADER_BIN) $(WORKER_BIN) $(SOURCE_BIN) $(OP_IDENTITY_BIN) $(OP_FILTER_BIN) $(OP_AGGREGATE_BIN) $(OP_TRANSFORM_BIN)

$(TARGET): $(LIB_OBJS) $(OBJDIR)/main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(AGENT_BIN): $(LIB_OBJS) $(OBJDIR)/agent_main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(LEADER_BIN): $(LIB_OBJS) $(OBJDIR)/leader_main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(WORKER_BIN): $(LIB_OBJS) $(OBJDIR)/worker_main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(SOURCE_BIN): $(LIB_OBJS) $(OBJDIR)/source_main.o
	$(CXX) $^ -o $@ $(LDFLAGS)

$(OP_IDENTITY_BIN): apps/op_identity.cpp | $(BINDIR)
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

$(OP_FILTER_BIN): apps/op_filter.cpp $(OBJDIR)/rs_tuple.o $(OBJDIR)/rs_common.o | $(BINDIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(OP_AGGREGATE_BIN): apps/op_aggregate.cpp $(OBJDIR)/rs_tuple.o $(OBJDIR)/rs_common.o | $(BINDIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(OP_TRANSFORM_BIN): apps/op_transform.cpp $(OBJDIR)/rs_tuple.o $(OBJDIR)/rs_common.o | $(BINDIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(OBJDIR)/%.o: $(SRCDIR)/%.cpp | $(OBJDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(OBJDIR)/%.o: %.cpp | $(OBJDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(OBJDIR):
	mkdir -p $@

# 用法：make run ID=3
run: $(TARGET)
	./$(TARGET) -i $(ID)

clean:
	rm -rf $(BINDIR) logs data

# ---- tests ----
# 用法：make test             跑全部測試
#       make test T=kvstore   只跑檔名含 kvstore 的測試
#       ../MP3/bin/tests/test_kvstore strong   只跑名字含 strong 的 case（要在 repo 根目錄執行）
# 測試從 repo 根目錄執行，因為程式用相對路徑讀 MP2/config。
# src/ 會另外編一份並開啟標準庫檢查：對空的 optional 用 -> 或越界存取會直接 abort。
TESTDIR       := $(BINDIR)/tests
TEST_OBJDIR   := $(TESTDIR)/obj
TEST_CXXFLAGS := $(CXXFLAGS) -D_GLIBCXX_ASSERTIONS -D_LIBCPP_HARDENING_MODE=_LIBCPP_HARDENING_MODE_EXTENSIVE
TESTS         := test_dkvs_client test_agent_leader test_pipeline test_exactly_once test_autoscaling
TEST_BINS     := $(addprefix $(TESTDIR)/,$(TESTS))
TEST_LIB_OBJS := $(patsubst $(SRCDIR)/%.cpp,$(TEST_OBJDIR)/%.o,$(wildcard $(SRCDIR)/*.cpp))

.PHONY: test
test: $(TEST_BINS)
	@cd .. && fail=0; for t in $(TESTS); do \
	  case $$t in *$(T)*) MP4/$(TESTDIR)/$$t || fail=1;; esac; \
	done; exit $$fail

# 用法：make test_demo                  在本機開 10 個 node 跑 demo 的 Test 1-3（tests/test.cpp）
#       make test_demo ARGS="--seed 7"  重跑同一組隨機選擇
.PHONY: test_demo
test_demo: $(TARGET) $(TESTDIR)/test
	cd .. && MP4/$(TESTDIR)/test $(ARGS)

$(TESTDIR)/%: tests/%.cpp $(TEST_LIB_OBJS) | $(TEST_OBJDIR)
	$(CXX) $(TEST_CXXFLAGS) $< $(TEST_LIB_OBJS) -o $@ $(LDFLAGS)

$(TEST_OBJDIR)/%.o: $(SRCDIR)/%.cpp | $(TEST_OBJDIR)
	$(CXX) $(TEST_CXXFLAGS) -c $< -o $@

$(TEST_OBJDIR):
	mkdir -p $@

-include $(DEPS) $(TEST_LIB_OBJS:.o=.d) $(TEST_BINS:=.d) $(TESTDIR)/test.d
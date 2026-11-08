# MP3 Makefile
CXX      ?= g++
CXXFLAGS := -std=c++17 -Wall -Wextra -g -O2 -pthread -Iinclude -MMD -MP
LDFLAGS  := -pthread

SRCDIR := src
BINDIR := bin
OBJDIR := $(BINDIR)/obj

SRCS := $(wildcard $(SRCDIR)/*.cpp) main.cpp
OBJS := $(patsubst %.cpp,$(OBJDIR)/%.o,$(notdir $(SRCS)))
DEPS := $(OBJS:.o=.d)

TARGET := $(BINDIR)/mp3

.PHONY: all clean run

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(OBJS) -o $@ $(LDFLAGS)

$(OBJDIR)/%.o: $(SRCDIR)/%.cpp | $(OBJDIR)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(OBJDIR)/main.o: main.cpp | $(OBJDIR)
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
TESTS         := test_connection test_store test_kvstore test_step1 test_step2
TEST_BINS     := $(addprefix $(TESTDIR)/,$(TESTS))
TEST_LIB_OBJS := $(patsubst $(SRCDIR)/%.cpp,$(TEST_OBJDIR)/%.o,$(wildcard $(SRCDIR)/*.cpp))

.PHONY: test
test: $(TEST_BINS)
	@cd .. && fail=0; for t in $(TESTS); do \
	  case $$t in *$(T)*) MP3/$(TESTDIR)/$$t || fail=1;; esac; \
	done; exit $$fail

# 用法：make test_demo                  在本機開 10 個 node 跑 demo 的 Test 1-3（tests/test.cpp）
#       make test_demo ARGS="--seed 7"  重跑同一組隨機選擇
.PHONY: test_demo
test_demo: $(TARGET) $(TESTDIR)/test
	cd .. && MP3/$(TESTDIR)/test $(ARGS)

$(TESTDIR)/%: tests/%.cpp $(TEST_LIB_OBJS) | $(TEST_OBJDIR)
	$(CXX) $(TEST_CXXFLAGS) $< $(TEST_LIB_OBJS) -o $@ $(LDFLAGS)

$(TEST_OBJDIR)/%.o: $(SRCDIR)/%.cpp | $(TEST_OBJDIR)
	$(CXX) $(TEST_CXXFLAGS) -c $< -o $@

$(TEST_OBJDIR):
	mkdir -p $@

-include $(DEPS) $(TEST_LIB_OBJS:.o=.d) $(TEST_BINS:=.d) $(TESTDIR)/test.d
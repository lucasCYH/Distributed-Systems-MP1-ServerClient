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

-include $(DEPS)
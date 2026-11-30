#pragma once

#include <sys/types.h>
#include <cstdio>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace rs {

// Manages a child operator executable (<op_exe> <op_args>) over stdin/stdout pipes.
// Protocol per input tuple:
//   Worker writes to child stdin:  <escaped_key>\t<escaped_value>\n
//   Child writes to stdout:        0 or more lines of <escaped_out_key>\t<escaped_out_value>\n
//                                  followed by "---END---\n"
class OperatorProcess
{
public:
    OperatorProcess();
    ~OperatorProcess();

    // Fork and exec `<exe>` with space-separated `args`. Returns true on success.
    bool start(const std::string &exe, const std::string &args);

    // Send one (key, value) tuple to the operator and collect all output (key, value) pairs.
    std::vector<std::pair<std::string, std::string>> process(const std::string &key,
                                                             const std::string &value);

    // Terminate the child operator process and close pipes.
    void stop();

private:
    pid_t child_pid;
    FILE *to_child;   // Connected to child's stdin
    FILE *from_child; // Connected to child's stdout
    std::mutex io_mx; // Serializes stdin/stdout exchanges per worker
};

} // namespace rs

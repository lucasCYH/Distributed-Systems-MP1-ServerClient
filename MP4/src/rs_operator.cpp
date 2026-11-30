#include <rs_operator.hpp>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <sstream>
#include <rs_tuple.hpp>

namespace rs {

OperatorProcess::OperatorProcess()
    : child_pid(-1), to_child(nullptr), from_child(nullptr) {}

OperatorProcess::~OperatorProcess()
{
    stop();
}

bool OperatorProcess::start(const std::string &exe, const std::string &args)
{
    stop();

    // Create two unidirectional pipes:
    // pipe_in:  parent writes -> child reads (stdin)
    // pipe_out: child writes  -> parent reads (stdout)
    int pipe_in[2];
    int pipe_out[2];
    if (::pipe(pipe_in) != 0)
    {
        return false;
    }
    if (::pipe(pipe_out) != 0)
    {
        ::close(pipe_in[0]);
        ::close(pipe_in[1]);
        return false;
    }

    pid_t pid = ::fork();
    if (pid < 0)
    {
        ::close(pipe_in[0]);
        ::close(pipe_in[1]);
        ::close(pipe_out[0]);
        ::close(pipe_out[1]);
        return false;
    }

    if (pid == 0)
    {
        // Child process: wire pipes to stdin/stdout and close unused ends.
        ::dup2(pipe_in[0], STDIN_FILENO);
        ::dup2(pipe_out[1], STDOUT_FILENO);
        ::close(pipe_in[0]);
        ::close(pipe_in[1]);
        ::close(pipe_out[0]);
        ::close(pipe_out[1]);

        // Split space-separated args into argv for execvp.
        std::vector<std::string> tokens;
        tokens.push_back(exe);
        std::istringstream iss(args);
        std::string tok;
        while (iss >> tok)
        {
            tokens.push_back(tok);
        }

        std::vector<char *> argv_exec;
        for (std::string &t : tokens)
        {
            argv_exec.push_back(const_cast<char *>(t.c_str()));
        }
        argv_exec.push_back(nullptr);

        ::execvp(exe.c_str(), argv_exec.data());
        std::_Exit(127);
    }

    // Parent process: close child's ends and wrap our ends with stdio FILE*.
    ::close(pipe_in[0]);
    ::close(pipe_out[1]);

    child_pid = pid;
    to_child = ::fdopen(pipe_in[1], "w");
    from_child = ::fdopen(pipe_out[0], "r");
    if (!to_child || !from_child)
    {
        stop();
        return false;
    }
    return true;
}

std::vector<std::pair<std::string, std::string>> OperatorProcess::process(
    const std::string &key, const std::string &value)
{
    std::lock_guard<std::mutex> lock(io_mx);
    std::vector<std::pair<std::string, std::string>> outputs;
    if (!to_child || !from_child)
    {
        return outputs;
    }

    // Send one escaped "key\tvalue\n" line and flush immediately.
    std::string line_in = escape_field(key) + "\t" + escape_field(value) + "\n";
    if (std::fwrite(line_in.data(), 1, line_in.size(), to_child) != line_in.size())
    {
        return outputs;
    }
    std::fflush(to_child);

    // Read output lines until the operator prints "---END---\n".
    char buf[65536];
    while (std::fgets(buf, sizeof(buf), from_child) != nullptr)
    {
        std::string line(buf);
        // Strip trailing '\n' and '\r'.
        while (!line.empty() && (line.back() == '\n' || line.back() == '\r'))
        {
            line.pop_back();
        }
        if (line == "---END---")
        {
            break;
        }
        size_t tab_pos = line.find('\t');
        if (tab_pos == std::string::npos)
        {
            continue;
        }
        std::string out_k = unescape_field(line.substr(0, tab_pos));
        std::string out_v = unescape_field(line.substr(tab_pos + 1));
        outputs.emplace_back(std::move(out_k), std::move(out_v));
    }
    return outputs;
}

void OperatorProcess::stop()
{
    if (to_child)
    {
        std::fclose(to_child);
        to_child = nullptr;
    }
    if (from_child)
    {
        std::fclose(from_child);
        from_child = nullptr;
    }
    if (child_pid > 0)
    {
        ::kill(child_pid, SIGKILL);
        int status = 0;
        ::waitpid(child_pid, &status, 0);
        child_pid = -1;
    }
}

} // namespace rs

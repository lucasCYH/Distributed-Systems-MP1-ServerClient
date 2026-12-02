// Stateful AggregateByKey operator (Application 1, Stage 2).
// Usage: op_aggregate [ignored_args...]
//
// Maintains a running count per incoming key in memory.
// For each incoming "<escaped_key>\t<escaped_value>\n":
//   increments counts[key] and outputs "<escaped_key>\t<count>\n---END---\n".

#include <iostream>
#include <string>
#include <unordered_map>
#include <rs_tuple.hpp>

int main()
{
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    std::unordered_map<std::string, long long> counts;
    std::string line;
    while (std::getline(std::cin, line))
    {
        size_t tab_pos = line.find('\t');
        if (tab_pos == std::string::npos)
        {
            std::cout << "---END---\n" << std::flush;
            continue;
        }

        std::string key = rs::unescape_field(line.substr(0, tab_pos));
        long long new_count = ++counts[key];

        std::cout << rs::escape_field(key) << "\t"
                  << std::to_string(new_count) << "\n"
                  << "---END---\n" << std::flush;
    }
    return 0;
}

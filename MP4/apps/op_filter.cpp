// Generic Filter operator (used by Application 1 & Application 2).
// Usage: op_filter <pattern> [--key-col <N>]
//
// Reads "<escaped_key>\t<escaped_value>\n" from stdin.
// Performs case-sensitive substring matching of <pattern> against <value>.
// If matched:
//   - Without --key-col: outputs "<escaped_key>\t<escaped_value>\n---END---\n"
//   - With --key-col N:  extracts CSV column N (0-based) as the new output key
//                        (missing column -> "", single space ' ' kept as " ").
// If not matched:
//   - Outputs only "---END---\n" (0 tuples).

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>
#include <rs_tuple.hpp>

// Split a CSV line by ',' (handles simple quoted fields and empty trailing fields).
static std::vector<std::string> parse_csv_fields(const std::string &line)
{
    std::vector<std::string> fields;
    std::string cur;
    bool in_quotes = false;
    for (size_t i = 0; i < line.size(); ++i)
    {
        char c = line[i];
        if (c == '"')
        {
            in_quotes = !in_quotes;
        }
        else if (c == ',' && !in_quotes)
        {
            fields.push_back(cur);
            cur.clear();
        }
        else
        {
            cur.push_back(c);
        }
    }
    fields.push_back(cur);
    return fields;
}

int main(int argc, char **argv)
{
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    if (argc < 2)
    {
        std::cerr << "Usage: " << argv[0] << " <pattern> [--key-col <N>]\n";
        return 1;
    }

    std::string pattern = argv[1];
    int key_col = -1;
    for (int i = 2; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "--key-col" && i + 1 < argc)
        {
            key_col = std::atoi(argv[++i]);
        }
    }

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
        std::string val = rs::unescape_field(line.substr(tab_pos + 1));

        // Case-sensitive substring check.
        if (val.find(pattern) != std::string::npos)
        {
            std::string out_key = key;
            if (key_col >= 0)
            {
                std::vector<std::string> cols = parse_csv_fields(val);
                if (static_cast<size_t>(key_col) < cols.size())
                {
                    out_key = cols[static_cast<size_t>(key_col)];
                }
                else
                {
                    out_key = ""; // Missing data treated as empty string
                }
            }
            std::cout << rs::escape_field(out_key) << "\t"
                      << rs::escape_field(val) << "\n";
        }
        std::cout << "---END---\n" << std::flush;
    }
    return 0;
}

// Transform operator (Application 2, Stage 2).
// Usage: op_transform [--cols <start>-<end>]  (default: 0-2, i.e., first 3 CSV fields)
//
// Reads "<escaped_key>\t<escaped_value>\n" from stdin,
// extracts CSV fields 0..2 separated by commas, and outputs:
// "<escaped_key>\t<escaped_f0,f1,f2>\n---END---\n".

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>
#include <rs_tuple.hpp>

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

    int start_col = 0;
    int end_col = 2;
    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "--cols" && i + 1 < argc)
        {
            std::string range = argv[++i];
            size_t dash = range.find('-');
            if (dash != std::string::npos)
            {
                start_col = std::atoi(range.substr(0, dash).c_str());
                end_col = std::atoi(range.substr(dash + 1).c_str());
            }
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

        std::vector<std::string> cols = parse_csv_fields(val);
        std::string out_val;
        for (int c = start_col; c <= end_col; ++c)
        {
            if (c > start_col)
            {
                out_val += ",";
            }
            if (c >= 0 && static_cast<size_t>(c) < cols.size())
            {
                out_val += cols[static_cast<size_t>(c)];
            }
        }

        std::cout << rs::escape_field(key) << "\t"
                  << rs::escape_field(out_val) << "\n"
                  << "---END---\n" << std::flush;
    }
    return 0;
}

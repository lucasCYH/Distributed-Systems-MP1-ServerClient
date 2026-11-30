#include <rs_tuple.hpp>

#include <cstdlib>
#include <functional>
#include <rs_common.hpp>

namespace rs {

std::string escape_field(const std::string &s)
{
    std::string out;
    out.reserve(s.size());
    for (char c : s)
    {
        if (c == '\\')      out += "\\\\";
        else if (c == '|')  out += "\\p";
        else if (c == '\t') out += "\\t";
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else                out.push_back(c);
    }
    return out;
}

std::string unescape_field(const std::string &s)
{
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i)
    {
        if (s[i] == '\\' && i + 1 < s.size())
        {
            char next = s[i + 1];
            if (next == '\\')     { out.push_back('\\'); ++i; continue; }
            else if (next == 'p') { out.push_back('|');  ++i; continue; }
            else if (next == 't') { out.push_back('\t'); ++i; continue; }
            else if (next == 'n') { out.push_back('\n'); ++i; continue; }
            else if (next == 'r') { out.push_back('\r'); ++i; continue; }
        }
        out.push_back(s[i]);
    }
    return out;
}

size_t hash_partition(const std::string &key, size_t num_tasks)
{
    if (num_tasks == 0)
    {
        return 0;
    }
    return std::hash<std::string>{}(key) % num_tasks;
}

std::string serialize_routes(const std::vector<RouteEntry> &routes)
{
    std::vector<std::string> items;
    items.reserve(routes.size());
    for (const RouteEntry &r : routes)
    {
        items.push_back(r.task_id + "@" + r.ip + ":" + std::to_string(r.port));
    }
    return join_char(items, ',');
}

std::vector<RouteEntry> deserialize_routes(const std::string &s)
{
    std::vector<RouteEntry> routes;
    if (s.empty())
    {
        return routes;
    }
    std::vector<std::string> items = split_char(s, ',');
    for (const std::string &item : items)
    {
        size_t at_pos = item.find('@');
        size_t colon_pos = item.rfind(':');
        if (at_pos == std::string::npos || colon_pos == std::string::npos || colon_pos <= at_pos)
        {
            continue;
        }
        RouteEntry r;
        r.task_id = item.substr(0, at_pos);
        r.ip = item.substr(at_pos + 1, colon_pos - at_pos - 1);
        r.port = std::atoi(item.substr(colon_pos + 1).c_str());
        routes.push_back(r);
    }
    return routes;
}

} // namespace rs

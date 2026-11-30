// Identity operator (Application 0 / Test 0).
// Reads "<escaped_key>\t<escaped_value>\n" from stdin and echoes it unchanged,
// followed by "---END---\n".

#include <iostream>
#include <string>

int main()
{
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    std::string line;
    while (std::getline(std::cin, line))
    {
        std::cout << line << "\n---END---\n" << std::flush;
    }
    return 0;
}

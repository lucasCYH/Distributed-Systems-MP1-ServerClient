#include <string>
#include <unordered_map>
#include <mutex>
#include <connection.hpp>

std::string LOCAL_FILE_PATH = "MP3/.storage";

class LocalStorage {
public:
    LocalStorage(const std::string& dir);
    bool Write(const std::string& k, const std::string& v, const Tag& tag);
    std::vector<std::string> ListKeys();
    std::optional<std::pair<Tag, std::string>> Find(const std::string& k);
    void Restore();
    ~LocalStorage();
    
private:
    struct Entry { std::string k; std::string v; Tag tag; };
    bool _AppendEntry(const Entry& entry);
    int fd;
    std::mutex mx;
    std::string file_path;
    std::unordered_map<std::string, std::pair<Tag, std::string>> store;
};
#include <handler.hpp>
#include <connection.hpp>
#include <orchestrator.hpp>
#include <utils.hpp>

Response Handler::handleRequest(const Request& req) {
    switch (req.op)
    {
    case Op::READ:
    case Op::GET_LOCAL: {   // same local read; GET_LOCAL callers never repair
        const std::string src = (req.op == Op::GET_LOCAL) ? " (getfromreplica)" : "";
        logger->info("received get " + req.key + src + " from VM" + std::to_string(req.from));
        auto found = storage->Find(req.key);
        Response res{req.id, self_id, Status::NOT_FOUND, Tag{}, ""};
        if (found) {
            res.status = Status::OK;
            res.tag = found->first;
            res.value = found->second;
        }
        return res;
    }
    case Op::WRITE: {
        logger->info("received put " + req.key + " from VM" + std::to_string(req.from) +
                     " tag=" + tagStr(req.tag));
        bool ok = storage->Write(req.key, req.value, req.tag);
        logger->info("responded put " + req.key + " status=" + (ok ? "OK" : "ERROR"));
        if (!ok) return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
        return Response{req.id, self_id, Status::OK, req.tag, ""};
    }
    case Op::REPAIR: {
        auto before = storage->Find(req.key);
        bool stale = !before || before->first < req.tag;
        bool ok = storage->Write(req.key, req.value, req.tag);
        logger->info("read repair " + req.key + " from VM" + std::to_string(req.from) +
                     " tag=" + tagStr(req.tag) +
                     (!ok ? " write failed" : stale ? " (was stale, updated)" : " (already up to date)"));
        if (!ok) return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
        return Response{req.id, self_id, Status::OK, req.tag, ""};
    }
    case Op::MULTIPUT: {
        if (!kv_store) break;
        logger->info("received put " + req.key + " (multiput) from VM" +
                     std::to_string(req.from) + " bytes=" + std::to_string(req.value.size()));
        PutResult r = kv_store->Put(req.key, req.value);
        logger->info("responded put " + req.key + " (multiput) status=" +
                     statusStr(r.status) + " tag=" + tagStr(r.tag));
        return Response{req.id, self_id, r.status, r.tag, ""};
    }
    case Op::SET_MODE: {
        if (!kv_store) break;
        logger->info("set mode -> " + std::to_string(static_cast<int>(req.mode)) +
                     " from VM" + std::to_string(req.from));
        kv_store->SetMode(req.mode);
        return Response{req.id, self_id, Status::OK, Tag{}, ""};
    }
    case Op::GET_MODE: {
        if (!kv_store) break;
        return Response{req.id, self_id, Status::OK, Tag{}, std::string(1, static_cast<char>(kv_store->mode))};
    }
    case Op::CLIENT_PUT: {
        if (!kv_store) break;
        // Local RainStorm process delegates Put(key, value) to this DKVS node.
        PutResult r = kv_store->Put(req.key, req.value);
        return Response{req.id, self_id, r.status, r.tag, ""};
    }
    case Op::CLIENT_GET: {
        if (!kv_store) break;
        // Local RainStorm process delegates Get(key) to this DKVS node.
        GetResult r = kv_store->Get(req.key);
        return Response{req.id, self_id, r.status, r.tag, r.value};
    }
    default:
        break;
    }
    // Unknown ops (and SET_MODE without a KVStore) end up here.
    return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
}

#include <handler.hpp>
#include <connection.hpp>

Response Handler::handleRequest(const Request& req) {
    switch (req.op)
    {
    case Op::READ:
    case Op::GET_LOCAL: {   // same local read; GET_LOCAL callers never repair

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
        if (!storage->Write(req.key, req.value, req.tag))
            return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
        return Response{req.id, self_id, Status::OK, req.tag, ""};
    }
    case Op::MULTIPUT: {
        if (!kv_store) break;
        PutResult r = kv_store->Put(req.key, req.value);
        return Response{req.id, self_id, r.status, r.tag, ""};
    }
    case Op::SET_MODE: {
        if (!kv_store) break;
        kv_store->SetMode(req.mode);
        return Response{req.id, self_id, Status::OK, Tag{}, ""};
    }
    case Op::GET_MODE: {
        if (!kv_store) break;
        return Response{req.id, self_id, Status::OK, Tag{}, std::string(1, static_cast<char>(kv_store->mode))};
    }
    default:
        break;
    }
    // Unknown ops (and SET_MODE without a KVStore) end up here.
    return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
}

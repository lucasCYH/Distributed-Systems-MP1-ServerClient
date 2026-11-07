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
    case Op::SET_MODE: {

    }
    default:
        break;
    }
    // SET_MODE (not implemented yet) and unknown ops end up here.
    return Response{req.id, self_id, Status::ERROR, Tag{}, ""};
}

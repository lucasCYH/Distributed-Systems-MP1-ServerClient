#include <dkvs_client.hpp>

DKVSClient::DKVSClient(const std::string &ip, int kv_port)
    : next_req_id(1), timeout_ms(2000)
{
    // Fill in the target Node structure expected by rpc::Call.
    target_node.node_id = 0; // External client does not need a gossip node ID
    target_node.ip = ip;
    target_node.port = std::to_string(kv_port);
    target_node.heartbeat = 0;
}

bool DKVSClient::Put(const std::string &key, const std::string &value)
{
    // Build a CLIENT_PUT request; the local DKVS node will fill in tag & run quorum Put.
    Request req;
    req.id = next_req_id.fetch_add(1);
    req.from = 0;
    req.op = Op::CLIENT_PUT;
    req.mode = Mode::EVENTUAL_NORR; // Local handler delegates directly to kv_store->Put
    req.key = key;
    req.tag = Tag{};
    req.value = value;

    // Send the RPC synchronously and wait for the response.
    std::optional<Response> resp = rpc::Call(target_node, req, timeout_ms);
    if (!resp.has_value())
    {
        return false; // Network failure or timeout
    }
    return resp->status == Status::OK;
}

std::optional<std::string> DKVSClient::Get(const std::string &key)
{
    // Build a CLIENT_GET request; the local DKVS node will run quorum Get.
    Request req;
    req.id = next_req_id.fetch_add(1);
    req.from = 0;
    req.op = Op::CLIENT_GET;
    req.mode = Mode::EVENTUAL_NORR; // Local handler delegates directly to kv_store->Get
    req.key = key;
    req.tag = Tag{};
    req.value = "";

    // Send the RPC synchronously and check if the key exists.
    std::optional<Response> resp = rpc::Call(target_node, req, timeout_ms);
    if (!resp.has_value() || resp->status != Status::OK)
    {
        return std::nullopt;
    }
    return resp->value;
}

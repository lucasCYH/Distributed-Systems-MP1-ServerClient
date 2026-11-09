consistent hashing
map machines (aka nodes) and keys to points on a ring.



remote machine -> machine id

Consider one machine,


## Component 1: heartbeat
Same as MP2
How to include ?
HeartBear::GetMembershipList()

## component 2: local filesystem 
local filesystem:
  store(key, value)
  read(key) -> value
  restore()

There are 5 nodes recorded in one (ring table), and this table is different from membership list.

The membership list is used for O(1) lookup, and the ring list is for replica.

## component 3: connection:
Connection:
  _readFull();
  _writeFull();
  serve()
  send()

struct Request:
  ID uint64
  From uint32
  Status Status
  Mode Mode
  Value []byte

struct Response:
  ID uint64
  From uint32
  Status Status
  Mode Mode
  Value []byte

class Connection {
public:
    // 送一個請求，超時回 nullopt
    std::optional<Response> Call(NodeID to, const Request& req,
                                 std::chrono::milliseconds timeout);
    // listen 並把每個請求交給 handler
    void Serve(uint16_t port, std::function<Response(const Request&)> handler);
};

Call(NodeID to, const Request& req)
  

Serve(uint16_t port, std::function<Response(const Request&)> handler)
  listen_fd = socket(); setsockopt(SO_REUSEADDR); bind(port); listen()
  while (cfd = accept(listen_fd)):
  thread([cfd]{
    setTimeout(cfd)
    readFull(len) → readFull(payload) → req = deserialize
    resp = handler(req)
    writeFull(serialize(resp))
    close(cfd)
  }).detach()


request key:
Status: 

serve: accepting request
  1. parse request
  2. RemoteStorage::PUT()
  3. RemoteStorage::GET()

Client i -> PUT

## component 4: RemoteStorage:

PUT()
  Request for N machines -> <value, tag>
  get the largest tag in Quorum <tag> + 1
  write back to all machines
  wait for top N

PUT: strong
  Write to all replica nodes.
  Wait for Quorum (N+1)//2 responds.
  if fail
    return FAIL
  else 
    return SUC
  
PUT(key, v):
  Phase 1: 向 quorum 讀，取得 max ts
  tag = (max_ts + 1, self_id)
  Phase 2: 送 (tag, v) 給所有 replica，等 quorum 個 ack
  ack 不足 → FAIL，否則 → SUC
  

GET()
  request for N machines -> <value, tag>
  get the value with largest tag <value, tag>
  write back to N machines

  


  




Server:
messages:
  SetMode
  READ
  WRITE


unoredered_map<string, std::pair<Tag, string>>: <key, ts, value>

READ:
handleRequest
  1.  read local filesystem
        lock
        (unoredered_map for finding)
        unlock
  2.  if found
        OK, tag, value
      else
        NOT_FOUND, tag={0,0}

WRITE:
handleRequest
  1.  read local filesystem
    lock
    element = (unoredered_map for finding)
  2.  if need update
          append record to fs
          assign value to umap
        OK, tag
      else
        OK
    unlock
  
SETMODE:
  //

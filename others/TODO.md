# TODO

Five fixes that take this from "works on the happy path" to "defensible under
review." Ordered by impact. Items 1-3 are correctness bugs; 4-5 are the
structural changes that prevent the next round of them.

---

## 1. Client crashes entirely when a server sends nothing

**Where:** `client.cpp:38`

```cpp
result.content.compare(result.content.size() - DELIMITER.size(), ...)
```

If a server accepts the connection and then dies before writing a byte,
`content.size()` is 0, `size() - DELIMITER.size()` underflows `size_t`, and
`compare` throws `std::out_of_range`. The throw happens inside a `std::thread`
with no handler, so it calls `std::terminate` and kills the whole client —
including the 9 machines that answered correctly.

The existing tests miss it: machine 3 fails at `connect` (a different branch)
and machine 8 dies mid-stream (non-empty content).

- [ ] Guard the length before comparing:
      ```cpp
      bool complete = result.content.size() >= DELIMITER.size() &&
                      result.content.compare(
                          result.content.size() - DELIMITER.size(),
                          DELIMITER.size(), DELIMITER) == 0;
      ```
- [ ] Wrap the body of `worker_task` in try/catch — `std::stoi(cfg.port)` at
      `client.cpp:71` is the other throw site in a thread.
- [ ] Add a regression test for empty / truncated / exact-boundary responses.

---

## 2. `send()` is never looped — silent data truncation

**Where:** `server.cpp:108`, `client.cpp:83`

```cpp
send(target_fd, buffer, bytes, 0);   // return value ignored
```

`send` may accept fewer bytes than given. With 64 KiB chunks into a full socket
buffer (exactly the 500k-line case) it will, and the remainder is dropped
silently — the client sees a short, corrupted result. `SO_SNDTIMEO` is also set,
so `send` can return `-1`/`EAGAIN` partway through a large response. Most likely
source of flaky behavior under load.

- [ ] Add a shared helper and route every send through it:
      ```cpp
      // returns false if the peer went away
      static bool send_all(int fd, const char *buf, size_t len) {
        size_t sent = 0;
        while (sent < len) {
          ssize_t n = send(fd, buf + sent, len - sent, 0);
          if (n < 0) {
            if (errno == EINTR) continue;
            return false;
          }
          sent += static_cast<size_t>(n);
        }
        return true;
      }
      ```
- [ ] Same problem on the read side: `server.cpp:88` assumes one `recv` returns
      one whole request. Read until `'\n'`.

---

## 3. No `SO_REUSEADDR`, and setup failures are not fatal

**Where:** `server.cpp:66-85`

Restarting a server inside the `TIME_WAIT` window makes `bind` fail. Because
`bind` at line 71 only prints and falls through, the process then runs
`listen`/`accept` on a broken socket forever — a server that looks alive but
accepts nothing. Already noted in `notes/notes.md` and never applied.

- [ ] Set the option before `bind`:
      ```cpp
      int yes = 1;
      setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
      ```
- [ ] Make `socket` / `bind` / `listen` failures `return 1` with a message on
      `stderr`, not `printf` + continue.
- [ ] Check `accept` for `-1` (line 85) instead of calling `recv(-1, ...)` in a
      spin loop.
- [ ] Check `popen` for `NULL` (line 106) before `fread`.

---

## 4. Share the wire protocol between client and server

**Where:** `client.cpp:19`, `server.cpp:112`

`"\n__STREAM_COMPLETE__\n"` is spelled out independently on both sides. Change
one and the failure mode is a silent hang until the 2-second timeout. The port
(`#define PORT 9080`) is duplicated too, and unused in both files.

- [ ] Create `protocol.hpp` holding the delimiter, the default port, and a
      comment describing the framing (request = one `\n`-terminated line;
      response = payload followed by the delimiter). Include from both sides.
- [ ] Move `send_all` from item 2 here.
- [ ] While in `client.cpp`: strip the delimiter *before* counting newlines, so
      the magic `line_num - 2` at line 41 disappears.
- [ ] Add `#pragma once` to `machine.hpp` — it has no include guard.

---

## 5. Write a README

Highest value per minute for a deliverable. Nothing currently explains the
system to someone who didn't write it.

- [ ] What it does: distributed grep across N machines, results merged by the
      client.
- [ ] The wire protocol, including the delimiter and why framing is needed.
- [ ] Build and run: local vs. cluster (`remote.sh deploy|start|stop`).
- [ ] How to reproduce the latency numbers.
- [ ] Known limitations, stated as deliberate decisions rather than oversights:
      `popen` runs request text through a shell (`server.cpp:106`); the server
      handles one connection at a time; thread-per-machine is intentional at
      N=10.

---

## Deliberately not doing

Thread pool, logging framework, config-parser library, `Transport` abstraction,
CMake, non-blocking `select` I/O. At this size each costs more than it returns.

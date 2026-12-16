# NetworkSync Roadmap

## 2026-12-15: refuse actions from senders with no resolved user

- [x] Every action from a remote sender whose user does not resolve is refused before the handler and before the admin check (PR #19). The local host path and a resolved sender with id 0 are unchanged.

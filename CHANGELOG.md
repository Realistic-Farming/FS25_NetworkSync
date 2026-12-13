# Changelog

All notable changes to FS25_NetworkSync will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Changelog tracking for this mod begins **2026-08-22** under the suite-wide ruling
(see the ecosystem ledger, entry for Arissani and Wizard). Prior history lives in
the repo's git history and README.

---

## [Unreleased]

### Fixed
- Multiplayer: an action from a player the server has not yet resolved to a user (the moments just after connecting) is refused for every action, not only admin ones. Before, such a sender reached handlers registered for everyone with no user id, the same value the host's own call passes, and a handler that reads that as the host ran it unchecked. The host's own call is unchanged.

## [2.2.0.0] - 2026-10-12

> **This is not a final release.** It gives everyone, testers and players, new or returning, everything we have built so far, so nobody has to wait on an old version any longer. The Realistic Farming suite is far from done: we are still building and expanding every mod, and completing it could take months, possibly a year. Expect changes and rough edges along the way, and please report anything that looks wrong.

### Fixed
- Multiplayer: a malformed or oversized sync or action message from a client can no longer stall a host or dedicated server. Each message is held to the size its sender can actually produce, and one that breaks that limit is dropped unread.
- Multiplayer: a server no longer reads sync data that only a server should send.

### Changed
- For mod authors: `requestAction` now warns once per action when it is given a keyed table instead of a list, because keyed arguments never reach the server.

### Fixed
- **A forged sync or action stream can no longer hang a server.** Every count the shared transport reads (frames per event, values per frame, action arguments) is now held to what its own writer can produce, and a stream above that is refused without being read further; the state-sync event, which only a server sends, reads nothing at all when it arrives at a server. Nothing changes for a legitimate client; nothing on the wire changes.
- **A mod that asks the server for an action with a keyed table is now warned once, in the log, on any machine.** The transport carries a positional array only, so such a request reached the server empty from a joined client while working for the host; the warning names the action and the key so the defect shows in singleplayer and host testing. Nothing is refused and nothing on the wire changes.

## [2.1.0.0] - 2026-09-18

### Added
- **Scoped per-connection delivery (NS-7).** An opt-in private route beside the public batch: `registerScopedModule`, `unregisterScopedModule`, `requestScopedFull` and `getScopedCapabilities` on the existing handle. Each subscribed client gets its own publication built from a trusted server-side actor context (farm, user, WAITING/RESOLVED/SPECTATOR/INVALID); chunks carry a full identity and are applied atomically only on the consumer's APPLIED result; unsupported protocol or application versions are terminal and never fall back to public traffic. A scoped id never enters the public frames.

### Changed
- `FS25_StateLedger` is no longer a hard modDesc dependency. NetworkSync runs its service standalone; the optional ledger bridges in companion mods are unaffected.

## [2.0.1.0] - 2026-08-26

### Added
- Changelog file established (suite ruling 2026-08-22).

### Fixed
- A blank join filename no longer aborts the rest of the sync during multiplayer join.
- The join handshake now latches on the server's reply instead of the client's own send.

## [2.0.0.1] - 2026-08-22

- First entry under changelog tracking.

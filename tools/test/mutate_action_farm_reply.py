# NetworkSync action farm/reply battery. Rows live in NS-action_farm_reply_test.lua; the other
# bars run with it.
#
# Each mutation bends one clause and must be KILLED by a named row. For each: assert the edit
# LANDED (exact occurrence count), run the suite, record KILLED/SURVIVED with the named rows,
# restore byte-for-byte and PROVE the restore with a hash. "DID NOT APPLY" never counts as a
# kill. KILLED* means killed only by a Lua error: a weak kill, a failure.
#
#
# Anchors are written with "\n"; in a CRLF file they are matched as "\r\n".
#
# Usage (from the repo root): py tools/test/mutate_action_farm_reply.py [id-prefix ...]
import hashlib, os, re, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
def p(rel): return os.path.join(ROOT, rel)

NS = "src/NetworkSync.lua"
EV = "src/RealisticFarmingSyncEvent.lua"

MUTATIONS = [
 ("A1-farm-from-args", NS,
  [("    local farmId, farmState = self:resolveConnectionFarm(connection)\n",
    "    local farmId, farmState = self:resolveConnectionFarm(connection)\n    if type(args) == \"table\" and type(args[1]) == \"number\" then farmId = args[1] end\n", 1)],
  "the farm is taken from what the client wrote"),
 ("A2-host-farm-for-remote", NS,
  [("        local ok, id = pcall(g_currentMission.getFarmId, g_currentMission, connection)\n        if ok then farmId = id end\n    end\n    if type(farmId)",
    "        local ok, id = pcall(g_currentMission.getFarmId, g_currentMission)\n        if ok then farmId = id end\n    end\n    if type(farmId)", 1)],
  "every sender is given the host's farm"),
 ("A3-legacy-handler-gets-a-third-argument", NS,
  [("pcall(action.onAction, userId, args)", "pcall(action.onAction, userId, args, farmId)", 1)],
  "an old handler is handed the farm: FertilizerDepot's third parameter (localFarmId) would change meaning"),
 ("A3b-ctx-and-args-swapped", NS,
  [("pcall(action.onRequest, ctx, args)", "pcall(action.onRequest, args, ctx)", 1)],
  "the new handler's arguments are reversed"),
 ("A4-connection-not-passed", NS,
  [("connection = connection, isHost", "connection = nil, isHost", 1)],
  "the handler never sees the connection"),
 ("A5-isHost-wrong", NS,
  [("isHost = (connection == nil)", "isHost = (connection ~= nil)", 1)],
  "isHost is inverted"),
 ("B1-false-is-ok", NS,
  [("    if r1 == false then\n        return NetworkSync.STATUS_REFUSED, cleanReason(r2)\n    elseif r1 == true then",
    "    if false then\n        return NetworkSync.STATUS_REFUSED, cleanReason(r2)\n    elseif r1 == true or r1 == false then", 1)],
  "a handler that returns false still reads as success (NS-E2 again)"),
 ("B2-nothing-is-ok", NS,
  [("    return NetworkSync.STATUS_NO_VERDICT, \"NO_VERDICT\"\nend", "    return NetworkSync.STATUS_OK, nil\nend", 1)],
  "a handler that returns nothing reads as success: every bare-return refusal in the suite says done"),
 ("B3-reply-broadcast", NS,
  [("            connection:sendEvent(RealisticFarmingActionReplyEvent.new(requestId, status, reason))",
    "            g_server:broadcastEvent(RealisticFarmingActionReplyEvent.new(requestId, status, reason))", 1)],
  "the reply goes to every client"),
 ("B4-handler-error-leaks-detail", NS,
  [("        return NetworkSync.STATUS_REFUSED, \"HANDLER_ERROR\"", "        return NetworkSync.STATUS_REFUSED, tostring(r1)", 1)],
  "the server's error text goes onto the wire"),
 ("B5-no-reason-cap", NS,
  [("    return string.sub(r, 1, NetworkSync.REASON_MAX)", "    return r", 1)],
  "an unbounded reason string"),
 ("C1-farmscoped-not-enforced", NS,
  [("    if action.farmScoped and farmState ~= \"RESOLVED\" then", "    if false and action.farmScoped and farmState ~= \"RESOLVED\" then", 1)],
  "farmScoped is accepted and ignored"),
 ("C2-farmscoped-for-all", NS,
  [("    if action.farmScoped and farmState ~= \"RESOLVED\" then", "    if farmState ~= \"RESOLVED\" then", 1)],
  "every action refuses a spectator: today's callers break"),
 ("C3-spectator-accepted", NS,
  [("        if farmId == FarmManager.SPECTATOR_FARM_ID then return farmId, \"SPECTATOR\" end\n", "", 1)],
  "farm 0 counts as a real farm"),
 ("D1-reply-honoured-on-server", EV,
  [("function RealisticFarmingActionReplyEvent:readStream(streamId, connection)\n    -- Only a server sends replies; a reply that reaches a server is forged: read none of it.\n    if g_currentMission ~= nil and g_currentMission:getIsServer() then\n        self.malformed = \"WRONG_SIDE\"\n        return\n    end\n",
    "function RealisticFarmingActionReplyEvent:readStream(streamId, connection)\n", 1)],
  "a forged reply is read on a server"),
 ("D2-callback-never-expires", NS,
  [("            if p.age >= NetworkSync.REPLY_TIMEOUT_MS then expired[#expired + 1] = id end", "", 1)],
  "a request whose reply never comes waits forever"),
 ("D3-no-eviction", NS,
  [("    while #self.pendingOrder >= NetworkSync.MAX_PENDING_REPLIES do\n        self:_finishPending(self.pendingOrder[1], nil, \"EVICTED\")\n    end\n", "", 1)],
  "the pending table grows without bound"),
 ("D4-late-reply-honoured-twice", NS,
  [("    local p = self.pendingReplies[requestId]\n    if p == nil then self:_dropPending(requestId) return end\n    self:_dropPending(requestId)",
    "    local p = self.pendingReplies[requestId]\n    if p == nil then self:_dropPending(requestId) return end", 1)],
  "a duplicate reply calls the callback again"),
 ("E1-old-server-sends-new-class", NS,
  [("if ev ~= nil and ev.eventId ~= nil then", "if ev ~= nil then", 1)],
  "a client sends the request class to a server that does not have it"),
 ("E2-callback-always-legacy-path-silent", NS,
  [("                pcall(onReply, nil, \"NO_REPLY\", actionId)\n", "", 1)],
  "an old server leaves the caller waiting with no answer"),
 ("E3-no-callback-uses-new-class", NS,
  [("            serverConn:sendEvent(RealisticFarmingActionEvent.new(actionId, args))\n            return true\n        end\n    end\n    return false",
    "            serverConn:sendEvent(RealisticFarmingActionRequestEvent.new(actionId, args, 0))\n            return true\n        end\n    end\n    return false", 1)],
  "callers without a callback start using the new class"),
 ("E4-host-callback-not-called", NS,
  [("        if onReply ~= nil then\n            local ok, r = statusToCallback(status, reason)", "        if false and onReply ~= nil then\n            local ok, r = statusToCallback(status, reason)", 1)],
  "the host's callback never runs"),
 ("F1-visibility-ignored", NS,
  [("    if schema.visibility ~= nil and schema.visibility ~= \"public\" then", "    if false then", 1)],
  "a module marked private is broadcast anyway"),
 ("F2-public-refused", NS,
  [("    if schema.visibility ~= nil and schema.visibility ~= \"public\" then", "    if schema.visibility ~= nil then", 1)],
  "an explicit public declaration is refused"),
 ("G1-host-requestaction-returns-outcome", NS,
  [("            if not okc then NSLogger.error(\"reply callback for '%s' failed: %s\", tostring(actionId), tostring(err)) end\n        end\n        return true\n    end\n    if g_client ~= nil then",
    "            if not okc then NSLogger.error(\"reply callback for '%s' failed: %s\", tostring(actionId), tostring(err)) end\n        end\n        return status == NetworkSync.STATUS_OK\n    end\n    if g_client ~= nil then", 1)],
  "requestAction returns the outcome on a host: FertilizerDepot's `~= false` check changes meaning"),
 ("G2-reply-wrong-requestid-order", EV,
  [("    streamWriteInt32(streamId, self.requestId)\n    streamWriteUInt8(streamId, self.status)", "    streamWriteUInt8(streamId, self.status)\n    streamWriteInt32(streamId, self.requestId)", 1)],
  "the reply writes its fields in another order than it reads"),
 ("H1-no-flush-before-reply", NS,
  [("        local okf, errf = pcall(self._broadcastDirty, self)\n", "        local okf, errf = true, nil\n", 1)],
  "the reply races ahead of the state it reports"),
 ("H2-flush-after-reply", NS,
  [("    if status ~= NetworkSync.STATUS_REFUSED then\n        local okf", "    if false then\n        local okf", 1)],
  "the flush is skipped"),
 ("H3-not-sent-ignored", NS,
  [("                if serverConn.isReadyForEvents == false then", "                if false then", 1)],
  "a send into the join window is reported as pending"),
 ("H4-no-verdict-reads-ok-on-client", NS,
  [("    return nil, reason or \"NO_VERDICT\"", "    return true, nil", 1)],
  "the client turns a no-verdict reply into success"),
 ("H5-onrequest-ignored", NS,
  [("    if action.onRequest ~= nil then\n        local ctx", "    if false then\n        local ctx", 1)],
  "an onRequest-only handler is called as onAction (nil)"),
 ("I1-reload-drops-callbacks", NS,
  [("    while #self.pendingOrder > 0 do self:_finishPending(self.pendingOrder[1], nil, \"RELOAD\") end\n", "", 1)],
  "a request pending across a mission change never gets an answer"),
 ("I2-malformed-gets-no-reply", EV,
  [("        if g_networkSync ~= nil and g_networkSync.replyRefusal ~= nil then\n            g_networkSync:replyRefusal(connection, self.requestId, \"MALFORMED\")\n        end\n", "", 1)],
  "an oversize request is dropped silently and the requester waits for the timeout"),
 ("I3-id-reuse", NS,
  [("    while self.pendingReplies[id] ~= nil do id = (id >= 2147483647) and 1 or (id + 1) end\n", "", 1)],
  "a wrapped request id lands on a pending one"),
]

def sha(b): return hashlib.sha256(b).hexdigest()


def run_suite():
    r = subprocess.run(["node", "run-tests.mjs"], cwd=os.path.join(ROOT, "tools", "test"),
                       capture_output=True, text=True, encoding="utf-8", errors="replace")
    out = r.stdout + r.stderr
    strip = lambda l: (re.sub(r"\x1b\[[0-9;]*m", "", l).strip()
                       .encode("ascii", "replace").decode("ascii"))
    fails = [strip(l) for l in out.splitlines() if "FAIL" in l and "assertions passed" not in l]
    crashes = [strip(l) for l in out.splitlines() if "Lua error while loading/running" in l]
    return r.returncode, fails, crashes


only = sys.argv[1:]
rc, fails, crashes = run_suite()
if rc != 0:
    print("BASELINE IS NOT GREEN; fix that before trusting any mutation result.")
    for l in fails[:10]:
        print("   " + l)
    sys.exit(2)
print("baseline green")

killed, crashkills, survived, badedit = [], [], [], []

for mid, rel, edits, why in MUTATIONS:
    if only and not any(mid.startswith(o) for o in only):
        continue
    path = p(rel)
    with open(path, "rb") as f:
        original = f.read()
    crlf = b"\r\n" in original
    enc = lambda s: (s.replace("\n", "\r\n") if crlf else s).encode("utf-8")

    ok, mutated = True, original
    for old, new, want in edits:
        ob, nb = enc(old), enc(new)
        n = mutated.count(ob)
        if n != want:
            badedit.append((mid, "anchor matched %dx, expected %d" % (n, want)))
            print("  !! %s: ANCHOR MISMATCH (%d != %d), mutation NOT applied" % (mid, n, want))
            ok = False
            break
        mutated = mutated.replace(ob, nb, want)
    if not ok:
        continue

    with open(path, "wb") as f:
        f.write(mutated)
    with open(path, "rb") as f:
        landed = f.read()
    if landed == original or landed != mutated:
        with open(path, "wb") as f:
            f.write(original)
        badedit.append((mid, "edit did not land"))
        print("  !! %s: EDIT DID NOT LAND" % mid)
        continue

    try:
        rc, fails, crashes = run_suite()
    finally:
        with open(path, "wb") as f:
            f.write(original)
    with open(path, "rb") as f:
        if sha(f.read()) != sha(original):
            print("  !! %s: RESTORE FAILED, stopping" % mid)
            sys.exit(3)

    named = [l for l in fails if l.startswith("FAIL ")]
    if rc != 0:
        killed.append(mid)
        tag = "KILLED  "
        if crashes and not named:
            crashkills.append(mid)
            tag = "KILLED* "
    else:
        survived.append((mid, why))
        tag = "SURVIVED"
    print("  %s %s  [%s]" % (tag, mid, rel))
    print("        (%s)" % why)
    for l in named[:4]:
        print("        " + l[:170])
    for l in crashes[:2]:
        print("        CRASH " + l[:170])

print("\n==== MUTATION RESULT ====")
print("killed   %d (of which %d only by a Lua error, marked KILLED*)" % (len(killed), len(crashkills)))
print("survived %d" % len(survived))
for mid, why in survived:
    print("   SURVIVED %s: %s" % (mid, why))
print("bad edit %d" % len(badedit))
for mid, why in badedit:
    print("   BAD EDIT %s: %s" % (mid, why))
print("all files restored byte-identical (hash-checked per mutation)")
sys.exit(1 if (survived or badedit or crashkills) else 0)

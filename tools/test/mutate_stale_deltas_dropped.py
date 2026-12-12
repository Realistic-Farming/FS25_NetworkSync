# NetworkSync stale-delta battery (audit row NS-T2): a DELTA a client holds before its module's
# first FULL is older than that FULL and is dropped when the FULL lands (src/NetworkSync.lua
# _dispatchModule). Rows live in NS-stale_deltas_dropped_test.lua and networksync_v2_test.lua.
#
# Each mutation bends one clause and must be KILLED by a named row. For each: assert the edit
# LANDED (exact occurrence count), run the suite, record KILLED/SURVIVED with the named rows,
# restore byte-for-byte and PROVE the restore with a hash. "DID NOT APPLY" never counts as a
# kill. KILLED* means killed only by a Lua error: a weak kill, a failure.
#
# Usage (from the repo root): python3 tools/test/mutate_stale_deltas_dropped.py [id-prefix ...]
import hashlib, os, re, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
def p(rel): return os.path.join(ROOT, rel)

NS = "src/NetworkSync.lua"

DROP = """        local pend = self.pendingDeltas[modId]
        if pend ~= nil then
            self.pendingDeltas[modId] = nil
            NSLogger.debug("dropped %d delta(s) for '%s' held before its snapshot (older than it)", #pend, modId)
        end
"""
FLUSH = """        local pend = self.pendingDeltas[modId]
        if pend ~= nil then
            self.pendingDeltas[modId] = nil
            if schema.onReadDelta ~= nil then
                for _, d in ipairs(pend) do
                    pcall(schema.onReadDelta, d)
                end
            end
        end
"""

MUTATIONS = [
 ("D1-old-behaviour-flush-all", NS, [(DROP, FLUSH, 1)],
  "held deltas are applied on top of the FULL again (the bug)"),
 ("D2-flush-only-the-last", NS,
  [(DROP, FLUSH.replace("for _, d in ipairs(pend) do", "for _, d in ipairs({ pend[#pend] }) do"), 1)],
  "only the newest held delta is applied over the FULL"),
 ("D3-keep-the-held-deltas", NS,
  [("            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped", "            NSLogger.debug(\"dropped", 1)],
  "held deltas stay queued after the FULL"),
 ("D4-drop-every-module", NS,
  [("            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped", "            self.pendingDeltas = {}\n            NSLogger.debug(\"dropped", 1)],
  "one module's FULL drops every other module's held deltas"),
 ("D5-drop-before-read-succeeds", NS,
  [("    if mode == NetworkSync.MODE_FULL then\n        local ok, err = pcall(schema.onReadState, values)",
    "    if mode == NetworkSync.MODE_FULL then\n        self.pendingDeltas[modId] = nil\n        local ok, err = pcall(schema.onReadState, values)", 1)],
  "a FULL whose read raises still throws the held deltas away"),
 ("D6-drop-only-with-onReadDelta", NS,
  [("        if pend ~= nil then\n            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped",
    "        if pend ~= nil and schema.onReadDelta ~= nil then\n            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped", 1)],
  "a module without onReadDelta keeps its held deltas forever"),
 ("D7-late-deltas-dropped-too", NS,
  [("        if schema.onReadDelta ~= nil then\n            local ok, err = pcall(schema.onReadDelta, values)",
    "        if false and schema.onReadDelta ~= nil then\n            local ok, err = pcall(schema.onReadDelta, values)", 1)],
  "a delta that arrives after the FULL is thrown away"),
 ("D8-snapshot-flag-never-set", NS,
  [("        self.snapshotReceived[modId] = true\n        -- NS-T2", "        -- NS-T2", 1)],
  "deltas stay held forever after the FULL"),
 ("D9-deltas-never-held", NS,
  [("        if not self.snapshotReceived[modId] then\n            local pend = self.pendingDeltas[modId] or {}", "        if false then\n            local pend = self.pendingDeltas[modId] or {}", 1)],
  "a delta before the FULL is applied at once"),
 ("D10-drop-only-when-several", NS,
  [("        if pend ~= nil then\n            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped",
    "        if pend ~= nil and #pend > 1 then\n            self.pendingDeltas[modId] = nil\n            NSLogger.debug(\"dropped", 1)],
  "a single held delta survives the FULL"),
 ("D11-snapshot-flag-before-read", NS,
  [("        local ok, err = pcall(schema.onReadState, values)\n        if not ok then", "        self.snapshotReceived[modId] = true\n        local ok, err = pcall(schema.onReadState, values)\n        if not ok then", 1)],
  "a failed FULL read marks the snapshot received"),
 ("D12-hold-keeps-only-newest", NS,
  [("            pend[#pend + 1] = values\n", "            pend = { values }\n", 1)],
  "the hold queue keeps one delta (the drop must still empty it)"),
 ("D13-drop-then-reapply-last", NS,
  [(DROP, DROP + "        if pend ~= nil and schema.onReadDelta ~= nil then pcall(schema.onReadDelta, pend[#pend]) end\n", 1)],
  "the newest held delta is replayed after the drop"),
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

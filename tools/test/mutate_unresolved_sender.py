# NetworkSync unresolved-sender battery (issue #18): _applyAction refuses a remote sender with no
# resolved user for every action, and still passes nil only for the host's own call.
# Rows live in NS-unresolved_sender_refused_test.lua; the other bars run with it.
#
# Each mutation bends one clause and must be KILLED by a named row. The edit must land
# (exact occurrence count), the suite runs, the file is restored and the restore hash-checked.
# KILLED* means killed only by a Lua error: a weak kill, a failure.
#
# Usage (from the repo root): python3 tools/test/mutate_unresolved_sender.py [id-prefix ...]
import hashlib, os, re, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
def p(rel): return os.path.join(ROOT, rel)

NS = "src/NetworkSync.lua"
G = "        if user == nil then\n            NSLogger.warning(\"action '%s' denied: the sender has no resolved user\", actionId)\n            return\n        end\n        userId = user:getId()\n"
MUTATIONS = [
 ("U1-guard-removed", NS,
  [(G, "        userId = user ~= nil and user:getId() or nil\n", 1)],
  "the original hole: no user passes as nil"),
 ("U2-guard-only-when-adminOnly", NS,
  [("        if user == nil then\n            NSLogger.warning(\"action '%s' denied: the sender", "        if user == nil and action.adminOnly then\n            NSLogger.warning(\"action '%s' denied: the sender", 1),
   ("        userId = user:getId()\n", "        userId = user ~= nil and user:getId() or nil\n", 1)],
  "refusal only for admin actions: adminOnly=false still leaks nil"),
 ("U3-guard-inverted", NS,
  [("        if user == nil then\n            NSLogger.warning(\"action '%s' denied: the sender", "        if user ~= nil then\n            NSLogger.warning(\"action '%s' denied: the sender", 1)],
  "resolved users refused instead"),
 ("U4-guard-also-on-host", NS,
  [("    local userId = nil\n    if connection ~= nil then\n", "    local userId = nil\n    if connection == nil and false then return end\n    if connection ~= nil then\n", 1),
   ("        userId = user:getId()\n    end\n", "        userId = user:getId()\n    else\n        return\n    end\n", 1)],
  "the host's own call is refused too"),
 ("U5-no-return", NS,
  [("denied: the sender has no resolved user\", actionId)\n            return\n", "denied: the sender has no resolved user\", actionId)\n", 1),
   ("        userId = user:getId()\n", "        userId = user ~= nil and user:getId() or nil\n", 1)],
  "logged but still dispatched"),
 ("U6-user-id-falsy-zero", NS,
  [("        userId = user:getId()\n", "        userId = user:getId() ~= 0 and user:getId() or nil\n", 1)],
  "user id 0 turns into nil"),
 ("U7-admin-check-dropped", NS,
  [("        if action.adminOnly and (user == nil or not user:getIsMasterUser()) then\n", "        if false then\n", 1)],
  "adminOnly no longer checked"),
 ("U8-nil-userid-always", NS,
  [("        userId = user:getId()\n", "        userId = nil\n", 1)],
  "resolved user id is dropped"),
 ("U9-guard-on-userManager-missing-passes", NS,
  [("        if user == nil then\n            NSLogger.warning(\"action '%s' denied: the sender", "        if user == nil and g_currentMission.userManager ~= nil then\n            NSLogger.warning(\"action '%s' denied: the sender", 1),
   ("        userId = user:getId()\n", "        userId = user ~= nil and user:getId() or nil\n", 1)],
  "no user manager: unresolved sender passes as nil"),
 ("U10-guard-by-connection-identity", NS,
  [("        if user == nil then\n            NSLogger.warning(\"action '%s' denied: the sender", "        if user == nil and connection.getIsServer ~= nil then\n            NSLogger.warning(\"action '%s' denied: the sender", 1),
   ("        userId = user:getId()\n", "        userId = user ~= nil and user:getId() or nil\n", 1)],
  "refusal depends on a connection method (test connections are plain tables)"),
 ("U11-no-warning-log", NS,
  [("            NSLogger.warning(\"action '%s' denied: the sender has no resolved user\", actionId)\n", "", 1)],
  "refused silently"),
 ("U12-server-gate-dropped", NS,
  [("    if g_currentMission == nil or not g_currentMission:getIsServer() then return end\n    local action = self.actions[actionId]", "    local action = self.actions[actionId]", 1)],
  "non-server peers run actions"),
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

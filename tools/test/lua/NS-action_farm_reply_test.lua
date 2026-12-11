-- NS-action_farm_reply_test.lua
--
-- Theme 3 part (c): the action API passes the farm and the connection, answers with a
-- reply, and refuses to broadcast a module marked private (NS-E1, NS-E2, NS-E3).
-- Every row goes through the real requestAction / event writeStream -> readStream /
-- registerAction / registerModule. Rows O are the backwards-compatibility bar: an
-- OLD-style handler function(userId, args) must behave as on development.
--
--!load: src/Logger.lua, src/RealisticFarmingSyncEvent.lua, src/NetworkSync.lua

NSLogger.debug = function() end
local WARN = {}
NSLogger.warning = function(fmt, ...) WARN[#WARN + 1] = string.format(fmt, ...) end
NSLogger.error = function(fmt, ...) WARN[#WARN + 1] = string.format(fmt, ...) end
local function warned(needle)
    for _, l in ipairs(WARN) do if l:find(needle, 1, true) then return true end end
    return false
end
local function group(name, fn)
    local ok, err = pcall(fn)
    if not ok then T.ok(name .. " [group raised: " .. tostring(err) .. "]", false) end
end

FarmManager = { SPECTATOR_FARM_ID = 0, GUIDED_TOUR_FARM_ID = 126, INVALID_FARM_ID = 127, MAX_FARM_ID = 8 }
-- The engine's rule (FSBaseMission.lua:1049-1067): a connection answers its player's farm,
-- no connection answers the local player's farm.
function g_currentMission:getFarmId(connection)
    if connection == nil then return self.hostFarm end
    return connection.farmId
end
g_currentMission.hostFarm = 1
g_currentMission.userManager = { getUserByConnection = function(_, c) return c and c.user or nil end }

-- On a core without the reply classes (development before this change) these stubs let the
-- file load, so every row reports itself instead of one load error hiding them all. A row
-- that needs a stubbed class raises inside its group and is reported as a failed group.
if RealisticFarmingActionRequestEvent == nil then
    local stub = function() error("class does not exist on this core") end
    RealisticFarmingActionRequestEvent = { new = stub, emptyNew = stub, eventClassName = "RealisticFarmingActionRequestEvent" }
    RealisticFarmingActionReplyEvent = { new = stub, emptyNew = stub, eventClassName = "RealisticFarmingActionReplyEvent" }
end

-- Event ids exist only on a client whose server has the class (network/Client.lua:410-417).
RealisticFarmingActionRequestEvent.eventId = 901
RealisticFarmingActionReplyEvent.eventId = 902

local function newConn(farmId, master, uid)
    local c = { farmId = farmId, user = MakeUser(uid or 5, master or false), sent = {} }
    c.sendEvent = function(self, ev) self.sent[#self.sent + 1] = ev end
    return c
end

--- The engine's delivery of one event: writeStream then readStream on the receiving core.
local function deliver(ev, core, asServer, connection, cls)
    local s = NewStream()
    ev:writeStream(s, nil)
    g_currentMission._isServer = asServer
    g_networkSync = core
    local rx = cls.emptyNew()
    StreamAudit.deliver(s, tostring(cls.eventClassName), function() rx:readStream(s, connection) end, true)
    return rx
end

local function serverCore()
    g_currentMission._isServer = true
    return NetworkSync.new()
end

local function clientCore(sentList)
    g_currentMission._isServer = false
    g_client = { getServerConnection = function()
        return { sendEvent = function(_, ev) sentList[#sentList + 1] = ev end }
    end }
    return NetworkSync.new()
end

-- ══ O. OLD-STYLE HANDLER: UNCHANGED ══════════════════════════════════════
group("O", function()
    local seen = {}
    local function old(...) local userId, args = ...; seen[#seen + 1] = { userId = userId, a = args[1], n = select("#", ...) } end
    local srv = serverCore()
    srv:registerAction("old", { onAction = old, adminOnly = false })
    local conn = newConn(3, false, 7)

    -- O1 remote, legacy event (what an old client sends)
    deliver(RealisticFarmingActionEvent.new("old", { 42 }), srv, true, conn, RealisticFarmingActionEvent)
    T.eq("O1 legacy event runs the old handler", #seen, 1)
    T.eq("O1 userId as before", seen[1] and seen[1].userId, 7)
    T.eq("O1 args as before", seen[1] and seen[1].a, 42)
    T.eq("O1 exactly two arguments, as before (FertilizerDepot's third parameter is never filled)", seen[1] and seen[1].n, 2)
    T.eq("O1 no reply sent to an old client", #conn.sent, 0)

    -- O2 host path
    g_currentMission._isServer = true
    g_networkSync = srv
    T.eq("O2 host requestAction still returns true", srv:requestAction("old", { 43 }), true)
    T.eq("O2 host old handler ran", #seen, 2)
    T.ok("O2 host userId nil as before", seen[2] and seen[2].userId == nil)
    T.eq("O2 host: two arguments", seen[2] and seen[2].n, 2)

end)
group("O3", function()
    local seen = {}
    local function old(userId, args) seen[#seen + 1] = { userId = userId, a = args[1] } end
    local srv = serverCore()
    srv:registerAction("old", { onAction = old, adminOnly = false })
    local conn = newConn(3, false, 7)
    -- O3 new request class, old handler
    deliver(RealisticFarmingActionRequestEvent.new("old", { 44 }, 9), srv, true, conn, RealisticFarmingActionRequestEvent)
    T.eq("O3 request-class event runs the old handler", #seen, 1)
    T.eq("O3 userId and args as before", (seen[1] and seen[1].userId or -1) * 100 + (seen[1] and seen[1].a or 0), 744)

    -- O4 an old handler that returns nothing is ok; an old handler registered adminOnly still gated
    srv:registerAction("oldAdmin", { onAction = old })
    deliver(RealisticFarmingActionEvent.new("oldAdmin", { 1 }), srv, true, conn, RealisticFarmingActionEvent)
    T.eq("O4 adminOnly default still denies a non-admin", #seen, 1)

    -- O5 a client without a callback sends the legacy event, as before
    local sent = {}
    local cli = clientCore(sent)
    cli:requestAction("old", { 5 })
    T.eq("O5 no callback: legacy event", sent[1] and sent[1].requestId, nil)
    T.ok("O5 no callback: it is the legacy class", sent[1] ~= nil and getmetatable(sent[1]).__index == RealisticFarmingActionEvent)
end)

-- ══ F. FARM AND CONNECTION ═══════════════════════════════════════════════
group("F", function()
    local got = {}
    local srv = serverCore()
    srv:registerAction("farmy", { adminOnly = false, onRequest = function(ctx, args)
        got[#got + 1] = { userId = ctx.userId, farmId = ctx.farmId, connection = ctx.connection, argFarm = args[1], isHost = ctx.isHost }
    end })
    local c2 = newConn(2, false, 11)
    local c4 = newConn(4, false, 12)

    deliver(RealisticFarmingActionEvent.new("farmy", { 99 }), srv, true, c2, RealisticFarmingActionEvent)
    T.eq("F1 farm is the sender's connection farm", got[1] and got[1].farmId, 2)
    T.ok("F1 connection passed", got[1] and got[1].connection == c2)
    T.eq("F1 userId unchanged", got[1] and got[1].userId, 11)

    deliver(RealisticFarmingActionRequestEvent.new("farmy", { 99 }, 3), srv, true, c4, RealisticFarmingActionRequestEvent)
    T.eq("F5 a second sender gets its own farm", got[2] and got[2].farmId, 4)
    T.ok("F5 and its own connection", got[2] and got[2].connection == c4)

    deliver(RealisticFarmingActionEvent.new("farmy", { 7 }), srv, true, c2, RealisticFarmingActionEvent)
    T.eq("F7 a farm forged in args is not the passed farm", got[3] and got[3].farmId, 2)
    T.eq("F7 (the args still carry what the client wrote)", got[3] and got[3].argFarm, 7)

    g_currentMission._isServer = true; g_networkSync = srv; g_currentMission.hostFarm = 6
    srv:requestAction("farmy", { 1 })
    T.eq("F4 host: the host's farm", got[4] and got[4].farmId, 6)
    T.ok("F4 host: connection nil", got[4] and got[4].connection == nil)
    T.eq("F4 host: isHost", got[4] and got[4].isHost, true)
    T.eq("F1 remote: not isHost", got[1] and got[1].isHost, false)
    g_currentMission.hostFarm = 1

    -- a forged request id (every field the client writes besides the args) gets no reply and no crash
    for name, rid in pairs({ negative = -5, zero = 0, huge = 2147483647 }) do
        local c = newConn(2, false, 40)
        deliver(RealisticFarmingActionRequestEvent.new("farmy", { 1 }, rid), srv, true, c, RealisticFarmingActionRequestEvent)
        T.eq("F8 request id " .. name .. ": " .. (rid > 0 and "one reply to the sender only" or "no reply"), #c.sent, rid > 0 and 1 or 0)
    end
    -- F4b: dedicated server code calling requestAction has no local player: farm nil
    g_currentMission._isServer = true; g_networkSync = srv; g_currentMission.hostFarm = nil
    local nGot = #got
    srv:requestAction("farmy", { 1 })
    T.ok("F4b dedicated: farm nil for an unflagged action", #got == nGot + 1 and got[#got].farmId == nil)
    local ranD = 0
    srv:registerAction("scopedD", { adminOnly = false, farmScoped = true, onRequest = function() ranD = ranD + 1 end })
    local stD, rsD
    srv:requestAction("scopedD", {}, function(ok, reason) stD, rsD = ok, reason end)
    T.ok("F4b dedicated: farmScoped refuses with NO_FARM", ranD == 0 and stD == false and rsD == "NO_FARM")
    g_currentMission.hostFarm = 1
    -- unflagged actions are unchanged for odd senders
    deliver(RealisticFarmingActionEvent.new("farmy", { 1 }), srv, true, newConn(0, false, 13), RealisticFarmingActionEvent)
    T.eq("F2 unflagged action still runs for a spectator", #got, 9)
    T.eq("F2 and sees farm 0", got[9] and got[9].farmId, 0)

    -- farmScoped
    local ran = 0
    srv:registerAction("scoped", { adminOnly = false, farmScoped = true, onRequest = function() ran = ran + 1 end })
    for name, farm in pairs({ spectator = 0, nilfarm = false, tour = 126, invalid = 127, toobig = 9, negative = -1 }) do
        local c = newConn(farm or nil, false, 20)
        ran = 0
        deliver(RealisticFarmingActionEvent.new("scoped", { 1 }), srv, true, c, RealisticFarmingActionEvent)
        T.eq("F6 farmScoped refuses " .. name, ran, 0)
    end
    ran = 0
    deliver(RealisticFarmingActionEvent.new("scoped", { 1 }), srv, true, newConn(3, false, 21), RealisticFarmingActionEvent)
    T.eq("F6 farmScoped runs for a real farm", ran, 1)
    g_currentMission._isServer = true; g_networkSync = srv; g_currentMission.hostFarm = 0
    srv:requestAction("scoped", { 1 })
    T.eq("F6 farmScoped refuses a spectating host", ran, 1)
    g_currentMission.hostFarm = 1
    srv:requestAction("scoped", { 1 })
    T.eq("F6 farmScoped runs for a host with a farm (single player)", ran, 2)
end)

-- ══ R. REPLY ═════════════════════════════════════════════════════════════
group("R", function()
    local srv = serverCore()
    srv:registerAction("okNil",   { adminOnly = false, onAction = function() end })
    srv:registerAction("ctxOk",   { adminOnly = false, onRequest = function(ctx) return ctx.farmId == 2 end })
    srv:registerAction("okTrue",  { adminOnly = false, onAction = function() return true end })
    srv:registerAction("no",      { adminOnly = false, onAction = function() return false, "BROKE" end })
    srv:registerAction("noBare",  { adminOnly = false, onAction = function() return false end })
    srv:registerAction("boom",    { adminOnly = false, onAction = function() error("secret detail") end })
    srv:registerAction("adm",     { adminOnly = true,  onAction = function() end })
    srv:registerAction("long",    { adminOnly = false, onAction = function() return false, string.rep("x", 200) end })
    local conn = newConn(2, false, 30)
    local other = newConn(3, false, 31)

    -- a client core that talks to this server through real events
    local sent = {}
    local cli = clientCore(sent)
    local results = {}
    local function ask(id)
        local before = #sent
        cli:requestAction(id, { 1 }, function(ok, reason, a) results[#results + 1] = { ok = ok, reason = reason, action = a } end)
        local ev = sent[before + 1]
        deliver(ev, srv, true, conn, RealisticFarmingActionRequestEvent)
        -- the server answered `conn` only; hand the reply to the client
        local reply = conn.sent[#conn.sent]
        conn.sent[#conn.sent] = nil
        if reply ~= nil then deliver(reply, cli, false, nil, RealisticFarmingActionReplyEvent) end
        return results[#results]
    end
    local r = ask("okNil");  T.ok("R1 nil return is NO VERDICT, never ok", r and r.ok == nil and r.reason == "NO_VERDICT")
    r = ask("ctxOk");        T.ok("R1 an onRequest handler's true is ok", r and r.ok == true and r.reason == nil)
    r = ask("okTrue");       T.ok("R1 true return is ok", r and r.ok == true)
    r = ask("no");           T.ok("R2 false, reason is a refusal with the reason", r and r.ok == false and r.reason == "BROKE")
    r = ask("noBare");       T.ok("R2 bare false is REFUSED", r and r.ok == false and r.reason == "REFUSED")
    r = ask("boom");         T.ok("R3 a raise is HANDLER_ERROR and the detail stays on the server", r and r.ok == false and r.reason == "HANDLER_ERROR")
    r = ask("adm");          T.ok("R4 non-admin is NOT_ADMIN", r and r.ok == false and r.reason == "NOT_ADMIN")
    r = ask("nothing");      T.ok("R5 unknown action is UNKNOWN_ACTION", r and r.ok == false and r.reason == "UNKNOWN_ACTION")
    r = ask("long");         T.eq("R6 reason is capped at 64", r and #r.reason, 64)
    T.eq("R6 the action id comes back", r and r.action, "long")
    T.eq("R7 replies went to the requester only", #other.sent, 0)
    T.eq("R7 every callback ran once", #results, 9)
    T.eq("R7 nothing left pending", #cli.pendingOrder, 0)

    -- R8 a reply for an id nobody waits for, and a duplicate, are ignored
    local called = 0
    local sent2 = {}
    local cli2 = clientCore(sent2)
    cli2:requestAction("okNil", {}, function() called = called + 1 end)
    local id = sent2[1].requestId
    deliver(RealisticFarmingActionReplyEvent.new(id + 50, 1, nil), cli2, false, nil, RealisticFarmingActionReplyEvent)
    T.eq("R8 unknown id ignored", called, 0)
    deliver(RealisticFarmingActionReplyEvent.new(id, 1, nil), cli2, false, nil, RealisticFarmingActionReplyEvent)
    deliver(RealisticFarmingActionReplyEvent.new(id, 1, nil), cli2, false, nil, RealisticFarmingActionReplyEvent)
    T.eq("R8 duplicate reply: callback once", called, 1)

    -- R9 a reply that reaches a server is read as nothing
    local s = NewStream()
    RealisticFarmingActionReplyEvent.new(1, 1, "x"):writeStream(s, nil)
    g_currentMission._isServer = true
    local rx = RealisticFarmingActionReplyEvent.emptyNew()
    rx:readStream(s, conn)
    T.eq("R9 reply on a server is WRONG_SIDE", rx.malformed, "WRONG_SIDE")
    T.eq("R9 and reads nothing", s.r, 0)

    -- R10 a forged request with a huge count is read short and never runs
    local s2 = NewStream()
    streamWriteString(s2, "okNil"); streamWriteInt32(s2, 5); streamWriteInt32(s2, 999999)
    local ran = false
    srv.actions.okNil.onAction = function() ran = true end
    g_networkSync = srv
    local rq = RealisticFarmingActionRequestEvent.emptyNew()
    rq:readStream(s2, conn)
    T.eq("R10 forged count is malformed", rq.malformed, "ARG_COUNT_OUT_OF_RANGE")
    local mrep = conn.sent[#conn.sent]
    T.ok("R10 and the requester is told MALFORMED, not left to time out", mrep ~= nil and mrep.status == 0 and mrep.reason == "MALFORMED")
    conn.sent[#conn.sent] = nil
    T.ok("R10 and never runs", not ran)

    -- R11 host: callback synchronous with the real result
    local hostRes
    g_currentMission._isServer = true; g_networkSync = srv
    srv:requestAction("no", {}, function(ok, reason) hostRes = { ok, reason } end)
    T.ok("R11 host callback is synchronous with the result", hostRes ~= nil and hostRes[1] == false and hostRes[2] == "BROKE")
    local hostRes2
    srv:requestAction("okNil", {}, function(ok, reason) hostRes2 = { ok, reason } end)
    T.ok("R11 host no verdict", hostRes2 ~= nil and hostRes2[1] == nil and hostRes2[2] == "NO_VERDICT")
    srv:requestAction("okTrue", {}, function(ok, reason) hostRes2 = { ok, reason } end)
    T.ok("R11 host ok", hostRes2 ~= nil and hostRes2[1] == true)
    local hostLong
    srv:requestAction("long", {}, function(ok, reason) hostLong = reason end)
    T.eq("R12 host path: a long reason is capped before it reaches the caller", hostLong and #hostLong, 64)
    T.eq("R11 host requestAction still returns true on a refusal", srv:requestAction("no", {}), true)
end)

-- ══ S. STATE BEFORE THE REPLY ═══════════════════════════════════════════
group("S", function()
    local srv = serverCore()
    local order = {}
    g_server = { broadcastEvent = function(_, ev) order[#order + 1] = "state" end }
    srv:registerModule("SMod", { onWriteState = function() return { 1 } end, onReadState = function() end })
    srv:registerAction("change", { adminOnly = false, onAction = function() srv:markDirty("SMod"); return true end })
    srv:registerAction("refuse", { adminOnly = false, onAction = function() srv:markDirty("SMod"); return false, "NO" end })
    local conn = newConn(2, false, 50)
    conn.sendEvent = function(_, ev) order[#order + 1] = "reply" end
    deliver(RealisticFarmingActionRequestEvent.new("change", {}, 4), srv, true, conn, RealisticFarmingActionRequestEvent)
    T.ok("S1 the changed state is sent before the reply", order[1] == "state" and order[2] == "reply")
    order = {}
    deliver(RealisticFarmingActionRequestEvent.new("refuse", {}, 5), srv, true, conn, RealisticFarmingActionRequestEvent)
    T.ok("S2 a refusal does not force a state flush (reply only)", order[1] == "reply" and order[2] == nil)
    g_server = nil
end)

-- ══ T. TIMEOUT, CAP, OLD SERVER ══════════════════════════════════════════
group("T", function()
    local sent = {}
    local cli = clientCore(sent)
    local res = {}
    cli:requestAction("a", {}, function(ok, reason) res[#res + 1] = { ok, reason } end)
    local id = sent[1].requestId
    cli:update(NetworkSync.REPLY_TIMEOUT_MS - 1)
    T.eq("T1 not expired early", #res, 0)
    cli:update(1)
    T.ok("T1 expires as unknown with TIMEOUT", res[1] ~= nil and res[1][1] == nil and res[1][2] == "TIMEOUT")
    deliver(RealisticFarmingActionReplyEvent.new(id, 1, nil), cli, false, nil, RealisticFarmingActionReplyEvent)
    T.eq("T2 a late reply is ignored", #res, 1)

    local cli2 = clientCore({})
    local evicted = {}
    for i = 1, NetworkSync.MAX_PENDING_REPLIES + 3 do
        cli2:requestAction("a", {}, function(ok, reason) if reason == "EVICTED" then evicted[#evicted + 1] = i end end)
    end
    T.eq("T3 pending is capped", #cli2.pendingOrder, NetworkSync.MAX_PENDING_REPLIES)
    T.eq("T3 the oldest were evicted", #evicted, 3)
    T.eq("T3 oldest first", evicted[1], 1)

    -- old server: the request class has no event id on this client
    local saved = RealisticFarmingActionRequestEvent.eventId
    RealisticFarmingActionRequestEvent.eventId = nil
    local sent3 = {}
    local cli3 = clientCore(sent3)
    local got
    cli3:requestAction("a", { 1 }, function(ok, reason) got = { ok, reason } end)
    RealisticFarmingActionRequestEvent.eventId = saved
    T.ok("C2 old server: legacy event sent", #sent3 == 1 and getmetatable(sent3[1]).__index == RealisticFarmingActionEvent)
    T.ok("C2 old server: callback gets nil, NO_REPLY at once", got ~= nil and got[1] == nil and got[2] == "NO_REPLY")
    T.eq("C2 nothing left pending", #cli3.pendingOrder, 0)

    -- join window: connection not ready for events
    g_client = { getServerConnection = function() return { isReadyForEvents = false, sendEvent = function() end } end }
    local ns5 = NetworkSync.new()
    local g5
    g_currentMission._isServer = false
    T.eq("T6 not ready: requestAction returns false", ns5:requestAction("a", {}, function(ok, reason) g5 = { ok, reason } end), false)
    T.ok("T6 not ready: callback gets nil, NOT_SENT", g5 ~= nil and g5[1] == nil and g5[2] == "NOT_SENT")
    T.eq("T6 nothing left pending", #ns5.pendingOrder, 0)
    g_client = nil

    -- a callback that raises does not break the loop or the core
    local cli4 = clientCore({})
    local sent4 = {}
    g_client = { getServerConnection = function() return { sendEvent = function(_, ev) sent4[#sent4 + 1] = ev end } end }
    cli4:requestAction("a", {}, function() error("caller bug") end)
    deliver(RealisticFarmingActionReplyEvent.new(sent4[1].requestId, 1, nil), cli4, false, nil, RealisticFarmingActionReplyEvent)
    T.eq("T4 raising callback is contained and cleared", #cli4.pendingOrder, 0)

    -- mission reload clears pending
    cli4:requestAction("a", {}, function() end)
    cli4:onMissionLoaded()
    T.eq("T5 mission load clears pending replies", #cli4.pendingOrder, 0)
    local reloadGot
    cli4:requestAction("a", {}, function(ok, reason) reloadGot = { ok, reason } end)
    cli4:onMissionLoaded()
    T.ok("T5 and the waiting callback gets nil, RELOAD", reloadGot ~= nil and reloadGot[1] == nil and reloadGot[2] == "RELOAD")
    -- id wrap never lands on a pending id
    local cli6 = clientCore({})
    cli6.nextRequestId = 2147483647
    cli6:requestAction("a", {}, function() end)
    cli6.nextRequestId = 2147483647
    cli6:requestAction("a", {}, function() end)
    T.eq("T7 wrapped ids skip a pending id", #cli6.pendingOrder, 2)
    T.ok("T7 and are distinct", cli6.pendingOrder[1] ~= cli6.pendingOrder[2])
end)

-- ══ P. PRIVACY DECLARATION ═══════════════════════════════════════════════
group("P", function()
    local ns = serverCore()
    local function mod(extra)
        local t = { onWriteState = function() return {} end, onReadState = function() end }
        for k, v in pairs(extra or {}) do t[k] = v end
        return t
    end
    T.ok("P1 no declaration registers", ns:registerModule("PubA", mod()))
    T.ok("P2 visibility public registers", ns:registerModule("PubB", mod({ visibility = "public" })))
    WARN = {}
    T.eq("P3 visibility farm is refused", ns:registerModule("PrivC", mod({ visibility = "farm" })), false)
    T.ok("P3 and says why", warned("registerScopedModule"))
    T.eq("P3 and is not registered", ns.schemas.PrivC, nil)
    T.eq("P4 any other value is refused too", ns:registerModule("PrivD", mod({ visibility = "private" })), false)
    T.eq("P4 including false", ns:registerModule("PrivE", mod({ visibility = false })), false)
end)

StreamAudit.report()
T.summary()

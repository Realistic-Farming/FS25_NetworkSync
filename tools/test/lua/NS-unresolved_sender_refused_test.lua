-- NS-unresolved_sender_refused_test.lua
--
-- Issue #18. A remote sender the engine has not resolved to a user yet (the join window)
-- used to reach an adminOnly = false handler with userId nil, the same value the host's
-- own call passes. Adopters read nil as the trusted host. The server now refuses such a
-- sender for every action, before the handler runs. The host's own call (connection nil)
-- still reaches the handler with nil, and a sender with a user is unchanged.
--
-- Rows go through the real RealisticFarmingActionEvent (writeStream, readStream, run)
-- and the real _applyAction.
--
--!load: src/Logger.lua, src/RealisticFarmingSyncEvent.lua, src/NetworkSync.lua

local WARN = {}
NSLogger.warning = function(fmt, ...) WARN[#WARN + 1] = string.format(fmt, ...) end
NSLogger.debug = function() end
NSLogger.error = function() end

local USERS = {}      -- connection -> user
local function setUsers(map)
    USERS = map
    g_currentMission.userManager = {
        getUserByConnection = function(_s, conn) return USERS[conn] end,
    }
end
local function user(id, master)
    return { getId = function() return id end, getIsMasterUser = function() return master end,
             getNickname = function() return "u" .. id end }
end
local function asServer() g_currentMission.getIsServer = function() return true end; g_client = nil end

local function deliver(ns, actionId, args, conn)
    local s = NewStream()
    RealisticFarmingActionEvent.new(actionId, args):writeStream(s, nil)
    g_networkSync = ns
    local rx = RealisticFarmingActionEvent.emptyNew()
    rx:readStream(s, conn)
end

local function setup(adminOnly)
    asServer()
    local ns = NetworkSync.new()
    local calls = {}
    ns:registerAction("a", { adminOnly = adminOnly, onAction = function(uid, args) calls[#calls + 1] = { uid = uid, args = args } end })
    return ns, calls
end

local connNew, connUser, connAdmin = {}, {}, {}

-- A. the hole
do
    local ns, calls = setup(false)
    setUsers({})
    deliver(ns, "a", { 1 }, connNew)
    T.eq("A1 adminOnly=false: a sender with no resolved user over the real event never reaches the handler", #calls, 0)
    T.eq("A2 the refusal is logged once, naming the action", #WARN, 1)
    T.ok("A2b the log line names the action", WARN[1] ~= nil and WARN[1]:find("'a'", 1, true) ~= nil)
    ns:_applyAction("a", { 1 }, connNew)
    T.eq("A3 direct _applyAction with a connection and no user is refused too", #calls, 0)
end

-- B. the legacy nil=host handler (the shape MarketDynamics, FertilizerDepot, WorkplaceTriggers use)
do
    asServer()
    local ns = NetworkSync.new()
    local paid = 0
    ns:registerAction("legacy", { adminOnly = false, onAction = function(uid, args)
        if uid == nil then paid = paid + args[1]; return end   -- nil = trusted host
        if uid == 7 then paid = paid + 1 end
    end })
    setUsers({})
    deliver(ns, "legacy", { 50000 }, connNew)
    T.eq("B1 a nil-trusting handler is not run by an unresolved remote sender", paid, 0)
    ns:requestAction("legacy", { 50000 })
    T.eq("B2 the host's own call still reaches it with nil (legacy path kept)", paid, 50000)
end

-- C. host call
do
    local ns, calls = setup(false)
    setUsers({})
    local ok = ns:requestAction("a", { 5 })
    T.eq("C1 host requestAction runs the handler with userId nil", #calls .. "/" .. tostring(calls[1] and calls[1].uid) .. "/" .. tostring(ok), "1/nil/true")
    local ns2, calls2 = setup(true)
    ns2:requestAction("a", { 5 })
    T.eq("C2 host call of an adminOnly action still runs", #calls2, 1)
end

-- D. a sender with a user
do
    local ns, calls = setup(false)
    setUsers({ [connUser] = user(4, false) })
    deliver(ns, "a", { 9 }, connUser)
    T.eq("D1 a resolved non-admin sender reaches an adminOnly=false handler with its id", #calls .. "/" .. tostring(calls[1] and calls[1].uid) .. "/" .. tostring(calls[1] and calls[1].args[1]), "1/4/9")
    setUsers({ [connUser] = user(0, false) })
    deliver(ns, "a", { 9 }, connUser)
    T.eq("D2 a user whose id is 0 is a user, not 'no user'", #calls .. "/" .. tostring(calls[2] and calls[2].uid), "2/0")
    local nsA, callsA = setup(true)
    setUsers({ [connUser] = user(4, false), [connAdmin] = user(1, true) })
    deliver(nsA, "a", { 1 }, connUser)
    deliver(nsA, "a", { 1 }, connAdmin)
    T.eq("D3 adminOnly: non-admin refused, admin runs", #callsA .. "/" .. tostring(callsA[1] and callsA[1].uid), "1/1")
end

-- E. adminOnly with no user (was already refused) and a missing user manager
do
    local ns, calls = setup(true)
    setUsers({})
    deliver(ns, "a", { 1 }, connNew)
    T.eq("E1 adminOnly with no user stays refused", #calls, 0)
    local ns2, calls2 = setup(false)
    g_currentMission.userManager = nil
    deliver(ns2, "a", { 1 }, connNew)
    T.eq("E2 no user manager at all: a remote sender is refused, not passed as nil", #calls2, 0)
    ns2:requestAction("a", { 1 })
    T.eq("E3 and the host call still runs without a user manager", #calls2, 1)
end

-- E4. a user object that cannot give an id counts as unresolved
do
    local ns, calls = setup(false)
    local noId = { getIsMasterUser = function() return false end }
    local nilId = { getId = function() return nil end, getIsMasterUser = function() return false end }
    setUsers({ [connUser] = noId, [connAdmin] = nilId })
    local ok1 = pcall(deliver, ns, "a", { 1 }, connUser)
    local ok2 = pcall(deliver, ns, "a", { 1 }, connAdmin)
    T.eq("E4 a user with no getId, or an id of nil, is refused and never raises", tostring(ok1) .. "/" .. tostring(ok2) .. "/" .. #calls, "true/true/0")
    local um = g_currentMission.userManager
    g_currentMission.userManager = {}
    local ok = pcall(deliver, ns, "a", { 1 }, connUser)
    T.eq("E5 a user manager without getUserByConnection refuses, never raises", tostring(ok) .. "/" .. #calls, "true/0")
    g_currentMission.userManager = um
end

-- F. not a server (client or singleplayer client side): nothing runs, no raise
do
    local ns, calls = setup(false)
    setUsers({})
    g_currentMission.getIsServer = function() return false end
    ns:_applyAction("a", { 1 }, connNew)
    ns:_applyAction("a", { 1 }, nil)
    T.eq("F1 on a non-server peer _applyAction runs nothing", #calls, 0)
    asServer()
end

-- G. an unknown action from an unresolved sender does not raise
do
    local ns = NetworkSync.new()
    setUsers({})
    local ok = pcall(deliver, ns, "nope", { 1 }, connNew)
    T.ok("G1 unknown action from an unresolved sender does not raise", ok)
end

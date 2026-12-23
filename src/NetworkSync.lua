-- =========================================================
-- FS25_NetworkSync - core class (v2)
-- =========================================================
-- Author: TisonK
-- =========================================================
-- Multiplayer network bedrock for the Realistic Farming ecosystem. One batched
-- 1Hz sync cycle replaces the per-mod event classes. v2 adds three paths on the
-- sound v1 base, all additive; a module that adopts none of them behaves exactly
-- as it did in v1.
--
--   g_networkSync:registerModule(modId, {
--       channel      = "<Mod>_Sync",
--       onWriteState = function() return { ...full array... } end,     -- server, v1, required
--       onReadState  = function(array) ...apply full... end,           -- client, v1, required
--       onWriteDelta = function() return { idx1, val1, idx2, ... } end,-- server, v2, optional
--       onReadDelta  = function(pairs) ...apply changed indices... end,-- client, v2, optional
--   })
--   g_networkSync:markDirty(modId)          -- flag for the next 1Hz batch
--   g_networkSync:syncNow(modId)            -- immediate FULL broadcast (admin settings)
--   g_networkSync:registerAction(id, spec)  -- server-authoritative action handler
--   g_networkSync:requestAction(id, args[, onReply]) -- client asks the server to run an action
--       registerAction(id, { onAction = function(userId, args)            -- unchanged, v1/v2
--                            | onRequest = function(ctx, args),         -- ctx = { userId, farmId, connection, isHost }
--                            adminOnly = true, farmScoped = false })
--       a handler returns true (ok), false[, reason] (refused) or nothing (no verdict)
--
-- Path 1 (delta): if a module implements onWriteDelta, its 1Hz update sends only the
--   changed (index,value) pairs as mode DELTA; snapshots and the drift floor always
--   send FULL via onWriteState. Two invariants: a client applies no DELTA for a module
--   until it has applied that module's FULL snapshot (deltas are held until then, and
--   dropped when it lands: they are older than it), and
--   a slow drift-floor FULL resync self-heals any missed delta.
-- Path 2 (chunking): any module payload over the event budget splits into ordered
--   chunks that reassemble on the client. Small modules are chunkCount 1.
-- Path 3 (action channel): the one sanctioned client-initiated write, server-authorized.
-- =========================================================

NetworkSync = NetworkSync or {}
local NetworkSync_mt = Class(NetworkSync)

NetworkSync.TICK_MS = 1000            -- 1Hz batch
NetworkSync.DRIFT_FLOOR_MS = 30000    -- slow full resync so a missed delta self-heals
NetworkSync.JOIN_REQUEST_MAX = 5      -- client full-sync request retries
NetworkSync.JOIN_REQUEST_INTERVAL = 2000

-- Action replies (client side). A request that asked for a reply waits at most this long
-- (client dt, a transport timeout and not game time) and at most this many are kept.
NetworkSync.REPLY_TIMEOUT_MS = 10000
NetworkSync.MAX_PENDING_REPLIES = 32
NetworkSync.REASON_MAX = 64

-- Verdict of a handler, as carried in a reply. NO_VERDICT is a handler that returned nothing:
-- the request ran and the handler did not say whether it worked. A requester must show "done"
-- only for OK.
NetworkSync.STATUS_REFUSED   = 0
NetworkSync.STATUS_OK        = 1
NetworkSync.STATUS_NO_VERDICT = 2

-- Per-module wire mode.
NetworkSync.MODE_FULL  = 0
NetworkSync.MODE_DELTA = 1

-- Conservative per-event payload budget in ESTIMATED bytes. Any module payload over
-- this splits into ordered chunks. The exact FS25 event ceiling is engine-side and not
-- exposed to Lua, so this is sized to a safe fraction of any plausible limit and is
-- TUNABLE ONLY with a confirmed engine number or a stress test - do not raise it on a
-- hunch. _estimateFrameBytes drives the split; the send-time offset check below is the
-- backstop if the estimate is ever wrong in the field.
NetworkSync.EVENT_BUDGET_BYTES = 8192
-- Send-time safety backstop (bytes). Far below any crash but above the budget, so an
-- over-budget event is caught in the log instead of silently risking a dropped event.
NetworkSync.EVENT_WARN_BYTES = 24576

function NetworkSync.new()
    local self = setmetatable({}, NetworkSync_mt)

    self.schemas       = {}    -- modId -> { channel, onWriteState, onReadState, onWriteDelta, onReadDelta }
    self.registerOrder = {}    -- stable iteration order
    self.dirtyMods     = {}    -- modId -> bool
    self.accumulator   = 0
    self.driftAccumulator = 0

    -- Server-authoritative action registry (Path 3)
    self.actions = {}          -- actionId -> { onAction, adminOnly, farmScoped }

    -- Client: requests waiting for a reply. requestId -> { cb, actionId, age }; the order
    -- list lets the oldest be evicted past MAX_PENDING_REPLIES.
    self.pendingReplies = {}
    self.pendingOrder   = {}
    self.nextRequestId  = 1

    -- Client reassembly + snapshot gating (Path 1/2)
    self.rxChunks        = {}  -- modId -> { count, mode, received, parts = {idx -> subarray} }
    self.snapshotReceived = {} -- modId -> bool (a FULL has been applied)
    self.pendingDeltas   = {}  -- modId -> array of delta arrays held until the snapshot lands, then dropped

    -- Client join-sync request state.
    --
    -- THERE IS NO "ASKED" FLAG ANY MORE, AND ITS ABSENCE IS THE FIX. Latching on our
    -- own send meant one unsendable request ended the handshake for the session; the
    -- retry budget below is spent against the server's REPLY instead. See update().
    self.needsFullSync   = false
    self.joinAttempts    = 0
    self.joinTimer       = 0

    return self
end

-- =========================================================
-- Registration
-- =========================================================

---@param modId string
---@param schema table  { channel?, onWriteState, onReadState, onWriteDelta?, onReadDelta? }
---@return boolean success
function NetworkSync:registerModule(modId, schema)
    if type(modId) ~= "string" or modId == "" then
        NSLogger.warning("registerModule: invalid modId '%s', ignoring", tostring(modId))
        return false
    end
    if type(schema) ~= "table"
        or type(schema.onWriteState) ~= "function"
        or type(schema.onReadState) ~= "function" then
        NSLogger.warning("registerModule('%s'): needs { onWriteState = fn, onReadState = fn }, ignoring", modId)
        return false
    end

    -- NS-7: an id is public or scoped, never both. A live scoped registration
    -- is preserved and the public request refused.
    if self.scopedSchemas ~= nil and self.scopedSchemas[modId] ~= nil then
        NSLogger.warning("registerModule('%s'): id is a live SCOPED module, refusing (kinds cannot mix)", modId)
        return false
    end

    -- A public module is broadcast whole to every client. A module that declares any
    -- other visibility (for example "farm") is asking for something this route cannot
    -- give, so it is refused loudly instead of being broadcast: use registerScopedModule.
    if schema.visibility ~= nil and schema.visibility ~= "public" then
        NSLogger.warning("registerModule('%s'): visibility '%s' cannot be honoured by the public route (it is sent to every client), refusing. Use registerScopedModule for per-farm data",
            modId, tostring(schema.visibility))
        return false
    end

    if self.schemas[modId] == nil then
        table.insert(self.registerOrder, modId)
    else
        NSLogger.warning("registerModule('%s'): already registered, overwriting", modId)
    end
    self.schemas[modId] = {
        channel      = schema.channel or (modId .. "_Sync"),
        onWriteState = schema.onWriteState,
        onReadState  = schema.onReadState,
        onWriteDelta = type(schema.onWriteDelta) == "function" and schema.onWriteDelta or nil,
        onReadDelta  = type(schema.onReadDelta)  == "function" and schema.onReadDelta  or nil,
    }
    NSLogger.debug("Registered module '%s' (channel %s%s)", modId, self.schemas[modId].channel,
        self.schemas[modId].onWriteDelta ~= nil and ", delta" or "")
    return true
end

-- Flag a module for the next 1Hz batch. Microscopic cost; safe to call often.
function NetworkSync:markDirty(modId)
    if self.schemas[modId] ~= nil then
        self.dirtyMods[modId] = true
    elseif self.scopedSchemas ~= nil and self.scopedSchemas[modId] ~= nil then
        -- NS-7: a scoped id routes through its scoped path and never enters
        -- the public dirty list.
        self:_scopedMarkDirty(modId)
    end
end

---Register a server-authoritative action (Path 3).
---@param actionId string
---@param spec table  { onAction = function(userId, args) | onRequest = function(ctx, args), adminOnly = boolean (default true), farmScoped = boolean (default false) }
---@return boolean success
function NetworkSync:registerAction(actionId, spec)
    if type(actionId) ~= "string" or actionId == "" then
        NSLogger.warning("registerAction: invalid actionId '%s', ignoring", tostring(actionId))
        return false
    end
    if type(spec) ~= "table" or (type(spec.onAction) ~= "function" and type(spec.onRequest) ~= "function") then
        NSLogger.warning("registerAction('%s'): needs { onAction = fn } or { onRequest = fn }, ignoring", actionId)
        return false
    end
    self.actions[actionId] = {
        onAction  = type(spec.onAction) == "function" and spec.onAction or nil,
        onRequest = type(spec.onRequest) == "function" and spec.onRequest or nil,
        adminOnly = spec.adminOnly ~= false,   -- default true: admin-gated
        farmScoped = spec.farmScoped == true,  -- default false: today's behaviour
    }
    NSLogger.debug("Registered action '%s' (adminOnly=%s)", actionId, tostring(self.actions[actionId].adminOnly))
    return true
end

-- =========================================================
-- Value-size estimate + chunk split (Path 2)
-- =========================================================

local function estimateValueBytes(v)
    local t = type(v)
    if t == "boolean" then return 2 end       -- tag + bool
    if t == "number"  then return 5 end        -- tag + int32/float32
    if t == "string"  then return 3 + #v end   -- tag + length + chars
    return 5
end

-- Bytes of one whole frame: modId string + 3 int32 + mode byte + subLength int32 + values.
local function estimateFrameBytes(modId, values)
    local bytes = (#modId + 2) + 4 + 4 + 1 + 4
    for i = 1, #values do
        bytes = bytes + estimateValueBytes(values[i])
    end
    return bytes
end

-- Split a value array into chunk sub-arrays, each within the payload budget. Always
-- returns at least one chunk (an empty array yields one empty chunk).
local function splitIntoChunks(arr, budgetBytes)
    local chunks = {}
    local cur = {}
    local curBytes = 0
    for i = 1, #arr do
        local vb = estimateValueBytes(arr[i])
        if #cur > 0 and (curBytes + vb) > budgetBytes then
            chunks[#chunks + 1] = cur
            cur = {}
            curBytes = 0
        end
        cur[#cur + 1] = arr[i]
        curBytes = curBytes + vb
    end
    if #cur > 0 or #chunks == 0 then
        chunks[#chunks + 1] = cur
    end
    return chunks
end

-- =========================================================
-- Server: serialize + frame + send
-- =========================================================

-- Serialize a module's payload. Returns (values, mode). Prefers DELTA when the module
-- implements onWriteDelta and forceFull is not set; falls back to FULL on any failure.
function NetworkSync:_serializeModule(modId, forceFull)
    local schema = self.schemas[modId]
    if schema == nil then return nil end

    if not forceFull and schema.onWriteDelta ~= nil then
        local ok, arr = pcall(schema.onWriteDelta)
        if ok and type(arr) == "table" then
            return arr, NetworkSync.MODE_DELTA
        elseif not ok then
            NSLogger.error("onWriteDelta failed for '%s': %s (falling back to full)", modId, tostring(arr))
        end
    end

    local ok, arr = pcall(schema.onWriteState)
    if not ok then
        NSLogger.error("onWriteState failed for '%s': %s", modId, tostring(arr))
        return nil
    elseif type(arr) ~= "table" then
        NSLogger.warning("onWriteState for '%s' returned %s, expected array", modId, type(arr))
        return nil
    end
    return arr, NetworkSync.MODE_FULL
end

-- Build frames for the given modIds and hand each packed event to send(event). Frames
-- are packed greedily under the event budget; a module bigger than the budget spans
-- multiple ordered chunk-frames. An empty DELTA (nothing changed) is skipped.
function NetworkSync:_sendModules(modIds, forceFull, send)
    local frames = {}
    for _, modId in ipairs(modIds) do
        local values, mode = self:_serializeModule(modId, forceFull)
        if values ~= nil and not (mode == NetworkSync.MODE_DELTA and #values == 0) then
            local chunks = splitIntoChunks(values, NetworkSync.EVENT_BUDGET_BYTES)
            local chunkCount = #chunks
            for idx = 1, chunkCount do
                frames[#frames + 1] = {
                    modId = modId, chunkIndex = idx - 1, chunkCount = chunkCount,
                    mode = mode, values = chunks[idx],
                }
            end
        end
    end
    if #frames == 0 then return end

    local batch = {}
    local batchBytes = 4   -- event frame-count header
    local function flush()
        if #batch > 0 then
            send(RealisticFarmingSyncEvent.new(batch))
            batch = {}
            batchBytes = 4
        end
    end
    for _, frame in ipairs(frames) do
        local fb = estimateFrameBytes(frame.modId, frame.values)
        if #batch > 0 and (batchBytes + fb) > NetworkSync.EVENT_BUDGET_BYTES then
            flush()
        end
        if fb + 4 > NetworkSync.EVENT_WARN_BYTES then
            NSLogger.warning("module '%s' chunk is %d est. bytes, over the safety warn size", frame.modId, fb)
        end
        batch[#batch + 1] = frame
        batchBytes = batchBytes + fb
    end
    flush()
end

-- Broadcast all currently-dirty modules to every client. Server only.
function NetworkSync:_broadcastDirty()
    local dirtyList = {}
    for modId, isDirty in pairs(self.dirtyMods) do
        if isDirty then
            dirtyList[#dirtyList + 1] = modId
            self.dirtyMods[modId] = false
        end
    end
    if #dirtyList == 0 or g_server == nil then return end
    self:_sendModules(dirtyList, false, function(event) g_server:broadcastEvent(event) end)
end

-- Slow full resync of every module so any client that dropped a delta self-heals.
function NetworkSync:_broadcastDriftFloor()
    if g_server == nil or #self.registerOrder == 0 then return end
    self:_sendModules(self.registerOrder, true, function(event) g_server:broadcastEvent(event) end)
    NSLogger.debug("drift floor: full resync of %d module(s)", #self.registerOrder)
end

-- Force one module out to all clients immediately as FULL (self-contained, no snapshot
-- dependency). For changes that must not wait for the 1Hz tick (e.g. an admin setting).
function NetworkSync:syncNow(modId)
    if g_currentMission == nil or not g_currentMission:getIsServer() or g_server == nil then
        return
    end
    if self.scopedSchemas ~= nil and self.scopedSchemas[modId] ~= nil then
        -- NS-7: FULL to each scoped subscriber, never a broadcast.
        self:_scopedSyncNow(modId)
        return
    end
    if self.schemas[modId] == nil then return end
    self.dirtyMods[modId] = false
    self:_sendModules({ modId }, true, function(event) g_server:broadcastEvent(event) end)
end

-- Send a full snapshot (every module, FULL) to one connection. Answers a join request.
function NetworkSync:sendFullSnapshotTo(connection)
    if g_currentMission == nil or not g_currentMission:getIsServer() or connection == nil then
        return
    end
    self:_sendModules(self.registerOrder, true, function(event) connection:sendEvent(event) end)
    NSLogger.debug("Sent full snapshot (%d module(s)) to a joining client", #self.registerOrder)
end

-- =========================================================
-- Server: action authorization + dispatch (Path 3)
-- =========================================================

--- The farm a connection is playing on, from the engine and never from a client's args.
--- connection nil is the local host (FSBaseMission:getFarmId answers the local player's
--- farm, FSBaseMission.lua:1050-1053; nil on a dedicated server). This is the CONNECTION's
--- farm only. Which farm answers for a field is a different question (theme 3 part a).
---@return number|nil farmId
---@return string state  "RESOLVED", "SPECTATOR", "INVALID" or "WAITING" (no farm yet)
function NetworkSync:resolveConnectionFarm(connection)
    local farmId = nil
    if g_currentMission ~= nil and g_currentMission.getFarmId ~= nil then
        local ok, id = pcall(g_currentMission.getFarmId, g_currentMission, connection)
        if ok then farmId = id end
    end
    if type(farmId) ~= "number" then return nil, "WAITING" end
    if FarmManager ~= nil then
        if farmId == FarmManager.SPECTATOR_FARM_ID then return farmId, "SPECTATOR" end
        if farmId == FarmManager.GUIDED_TOUR_FARM_ID or farmId == FarmManager.INVALID_FARM_ID
            or farmId > (FarmManager.MAX_FARM_ID or 8) or farmId < 0 then
            return farmId, "INVALID"
        end
    elseif farmId == 0 then
        return farmId, "SPECTATOR"
    elseif farmId < 0 then
        return farmId, "INVALID"
    end
    return farmId, "RESOLVED"
end

local function cleanReason(r)
    if type(r) ~= "string" or r == "" then return "REFUSED" end
    return string.sub(r, 1, NetworkSync.REASON_MAX)
end

-- Called from RealisticFarmingActionEvent:run / RealisticFarmingActionRequestEvent:run (a
-- remote client) or requestAction on a listen-server host (connection nil = the local
-- host, implicitly authorized).
--
-- A handler registered with onAction is called exactly as it always was: onAction(userId,
-- args), two arguments. A handler registered with onRequest is called as
-- onRequest(ctx, args) with ctx = { userId, farmId, connection, isHost }, built here on the
-- server from the connection and never from anything the client wrote. Either kind may
-- return true (STATUS_OK), false[, reason] (STATUS_REFUSED) or nothing (STATUS_NO_VERDICT).
---@return number|nil status  nil when this peer is not a server and nothing ran
---@return string|nil reason  set when refused, or "NO_VERDICT"
function NetworkSync:_applyAction(actionId, args, connection)
    if g_currentMission == nil or not g_currentMission:getIsServer() then return nil, "NOT_SERVER" end
    local action = self.actions[actionId]
    if action == nil then
        NSLogger.warning("action '%s': not registered, ignoring", tostring(actionId))
        return NetworkSync.STATUS_REFUSED, "UNKNOWN_ACTION"
    end

    local userId = nil
    if connection ~= nil then
        local user = g_currentMission.userManager and g_currentMission.userManager:getUserByConnection(connection)
        -- A remote sender the engine has not resolved to a user yet (the join window: events
        -- are read from a connection before its user is added) is refused for every action,
        -- adminOnly or not. A handler's userId nil must mean only "the host's own call"
        -- (connection nil above); several adopters read nil as the trusted host (issue #18).
        -- A user object that cannot give an id counts as unresolved.
        local id = (user ~= nil and user.getId ~= nil) and user:getId() or nil
        if id == nil then
            NSLogger.warning("action '%s' denied: the sender has no resolved user", actionId)
            return
        end
        if action.adminOnly and (user == nil or not user:getIsMasterUser()) then
            NSLogger.warning("action '%s' denied: %s is not admin",
                actionId, (user ~= nil and user.getNickname ~= nil) and user:getNickname() or "requester")
            return NetworkSync.STATUS_REFUSED, "NOT_ADMIN"
        end
        userId = id
    end

    local farmId, farmState = self:resolveConnectionFarm(connection)
    if action.farmScoped and farmState ~= "RESOLVED" then
        NSLogger.warning("action '%s' refused: the requester has no player farm (%s)", actionId, farmState)
        return NetworkSync.STATUS_REFUSED, "NO_FARM"
    end

    local ok, r1, r2
    if action.onRequest ~= nil then
        local ctx = { userId = userId, farmId = farmId, connection = connection, isHost = (connection == nil) }
        ok, r1, r2 = pcall(action.onRequest, ctx, args)
    else
        ok, r1, r2 = pcall(action.onAction, userId, args)
    end
    if not ok then
        NSLogger.error("action '%s' handler failed: %s", actionId, tostring(r1))
        return NetworkSync.STATUS_REFUSED, "HANDLER_ERROR"
    end
    if r1 == false then
        return NetworkSync.STATUS_REFUSED, cleanReason(r2)
    elseif r1 == true then
        return NetworkSync.STATUS_OK, nil
    end
    return NetworkSync.STATUS_NO_VERDICT, "NO_VERDICT"
end

--- Callback form of a status: ok is true, false, or nil (no verdict / unknown).
local function statusToCallback(status, reason)
    if status == NetworkSync.STATUS_OK then return true, nil end
    if status == NetworkSync.STATUS_REFUSED then return false, reason end
    return nil, reason or "NO_VERDICT"
end

--- Server: run a request that asked for a reply, and answer the requester (only that
--- connection, never a broadcast). requestId 0 is a request with no reply.
--- State BEFORE the reply: the public modules the handler marked dirty are flushed ahead of
--- the reply on the same ordered channel, so a UI that refreshes on "ok" reads the new state.
--- Scoped publications are NOT flushed here (that would run every producer for every
--- connection per request, a loop a client could drive); they arrive on their own 1 Hz
--- cadence, so a UI that reads scoped state must not assume it is current at the reply.
function NetworkSync:_applyActionAndReply(actionId, args, connection, requestId)
    local status, reason = self:_applyAction(actionId, args, connection)
    if status == nil or type(requestId) ~= "number" or requestId <= 0 or connection == nil then return status, reason end
    if status ~= NetworkSync.STATUS_REFUSED then
        local okf, errf = pcall(self._broadcastDirty, self)
        if not okf then NSLogger.error("flush before reply failed: %s", tostring(errf)) end
    end
    if RealisticFarmingActionReplyEvent ~= nil then
        pcall(function()
            connection:sendEvent(RealisticFarmingActionReplyEvent.new(requestId, status, reason))
        end)
    end
    return status, reason
end

--- Server: answer a request we refuse to run (a forged or oversize stream) with a refusal.
function NetworkSync:replyRefusal(connection, requestId, reason)
    if g_currentMission == nil or not g_currentMission:getIsServer() then return end
    if connection == nil or type(requestId) ~= "number" or requestId <= 0 or RealisticFarmingActionReplyEvent == nil then return end
    pcall(function()
        connection:sendEvent(RealisticFarmingActionReplyEvent.new(requestId, NetworkSync.STATUS_REFUSED, reason))
    end)
end

-- Client: a reply arrived. An id we are not waiting for (answered, expired, forged) is ignored.
function NetworkSync:_receiveReply(requestId, status, reason)
    if g_currentMission ~= nil and g_currentMission:getIsServer() then return end
    local ok, r = statusToCallback(status, cleanReason(reason))
    self:_finishPending(requestId, ok, r)
end

function NetworkSync:_dropPending(requestId)
    self.pendingReplies[requestId] = nil
    for i = #self.pendingOrder, 1, -1 do
        if self.pendingOrder[i] == requestId then table.remove(self.pendingOrder, i) break end
    end
end

function NetworkSync:_finishPending(requestId, ok, reason)
    local p = self.pendingReplies[requestId]
    if p == nil then self:_dropPending(requestId) return end
    self:_dropPending(requestId)
    if p.cb ~= nil then
        local okc, err = pcall(p.cb, ok, reason, p.actionId)
        if not okc then NSLogger.error("reply callback for '%s' failed: %s", tostring(p.actionId), tostring(err)) end
    end
end

function NetworkSync:_addPending(actionId, cb)
    local id = self.nextRequestId
    while self.pendingReplies[id] ~= nil do id = (id >= 2147483647) and 1 or (id + 1) end
    self.nextRequestId = (id >= 2147483647) and 1 or (id + 1)
    while #self.pendingOrder >= NetworkSync.MAX_PENDING_REPLIES do
        self:_finishPending(self.pendingOrder[1], nil, "EVICTED")
    end
    self.pendingReplies[id] = { cb = cb, actionId = actionId, age = 0 }
    self.pendingOrder[#self.pendingOrder + 1] = id
    return id
end

function NetworkSync:_expireReplies(dt)
    if #self.pendingOrder == 0 then return end
    local expired = {}
    for _, id in ipairs(self.pendingOrder) do
        local p = self.pendingReplies[id]
        if p ~= nil then
            p.age = p.age + dt
            if p.age >= NetworkSync.REPLY_TIMEOUT_MS then expired[#expired + 1] = id end
        end
    end
    for _, id in ipairs(expired) do self:_finishPending(id, nil, "TIMEOUT") end
end

--- A KEYED ARGS TABLE IS EMPTY ON THE WIRE. The action event writes args[1..#args]
--- (RealisticFarmingSyncEvent.lua:209-216), and a table with only string keys has
--- length zero, so a joined client's request arrives without its values and the
--- server's handler bails on the nil. On a host requestAction applies the table in
--- memory, so the defect never shows there: six senders in three mods shipped that
--- way (PLAYER-REPORTS row 199). Say so once per action, on both paths, so it shows in
--- singleplayer and host testing too. Warn only, never refuse: a refusal would break
--- a host running this NetworkSync with an older caller.
---@return boolean keyed  true when args carries a key outside 1..#args
function NetworkSync:_warnKeyedArgs(actionId, args)
    if type(args) ~= "table" then return false end
    local n = #args
    for k in pairs(args) do
        if type(k) ~= "number" or k < 1 or k > n or math.floor(k) ~= k then
            -- Keyed on the id's string form: a nil id (a misspelled action constant) must
            -- log, as the rest of requestAction does with it, never raise (Bob, #11).
            local memo = tostring(actionId)
            self.keyedArgsWarned = self.keyedArgsWarned or {}
            if not self.keyedArgsWarned[memo] then
                self.keyedArgsWarned[memo] = true
                NSLogger.warning("requestAction('%s'): args carries the key '%s', which the wire does not carry (args[1..#args] only); a joined client's request arrives without it. Send a positional array.",
                    tostring(actionId), tostring(k))
            end
            return true
        end
    end
    return false
end

---Client asks the server to run an action. On a listen-server host, applies directly.
---
--- The optional third argument asks for the server's answer:
---   onReply(ok, reason, actionId)
---     ok == true   the handler ran and did not refuse
---     ok == false  refused; reason is a short code (NOT_ADMIN, NO_FARM, UNKNOWN_ACTION,
---                  HANDLER_ERROR, or the handler's own string)
---     ok == nil    no verdict or outcome unknown: NO_VERDICT (the handler returned nothing),
---                  NOT_SENT (the connection is not ready; the callback runs before requestAction returns), TIMEOUT, EVICTED, RELOAD (mission change), or NO_REPLY (a server without the
---                  reply channel)
--- Called at most once. On a host it is called before requestAction returns. Without a
--- callback nothing changes from before: the legacy event is sent and no reply is made.
--- The return value is still "the request was handed over", never the outcome.
function NetworkSync:requestAction(actionId, args, onReply)
    self:_warnKeyedArgs(actionId, args)
    if type(onReply) ~= "function" then onReply = nil end
    if g_currentMission ~= nil and g_currentMission:getIsServer() then
        local status, reason = self:_applyAction(actionId, args, nil)
        if onReply ~= nil then
            local ok, r = statusToCallback(status, reason)
            local okc, err = pcall(onReply, ok, r, actionId)
            if not okc then NSLogger.error("reply callback for '%s' failed: %s", tostring(actionId), tostring(err)) end
        end
        return true
    end
    if g_client ~= nil then
        local serverConn = g_client:getServerConnection()
        if serverConn ~= nil then
            if onReply ~= nil then
                if serverConn.isReadyForEvents == false then
                    -- The join window: the engine would drop the send (Connection.lua:76).
                    pcall(onReply, nil, "NOT_SENT", actionId)
                    return false
                end
                -- A class the server does not have never gets an event id on this client
                -- (network/Client.lua:410-417), so the reply channel is absent: send the
                -- legacy event and report the outcome as unknown.
                local ev = RealisticFarmingActionRequestEvent
                if ev ~= nil and ev.eventId ~= nil then
                    local requestId = self:_addPending(actionId, onReply)
                    serverConn:sendEvent(ev.new(actionId, args, requestId))
                    return true
                end
                serverConn:sendEvent(RealisticFarmingActionEvent.new(actionId, args))
                pcall(onReply, nil, "NO_REPLY", actionId)
                return true
            end
            serverConn:sendEvent(RealisticFarmingActionEvent.new(actionId, args))
            return true
        end
    end
    return false
end

-- =========================================================
-- Client: receive frames, reassemble, dispatch (Path 1/2)
-- =========================================================

function NetworkSync:receiveFrames(frames)
    if type(frames) ~= "table" then return end
    for _, f in ipairs(frames) do
        self:_receiveFrame(f)
    end
end

function NetworkSync:_receiveFrame(f)
    if self.schemas[f.modId] == nil then
        return  -- a module we do not have installed
    end
    if (f.chunkCount or 1) <= 1 then
        self:_dispatchModule(f.modId, f.mode, f.values)
        return
    end

    -- Multi-chunk: buffer by index until every piece has arrived.
    local buf = self.rxChunks[f.modId]
    if buf == nil or buf.count ~= f.chunkCount or buf.mode ~= f.mode then
        buf = { count = f.chunkCount, mode = f.mode, received = 0, parts = {} }
        self.rxChunks[f.modId] = buf
    end
    if buf.parts[f.chunkIndex] == nil then
        buf.parts[f.chunkIndex] = f.values
        buf.received = buf.received + 1
    end
    if buf.received >= buf.count then
        local full = {}
        for i = 0, buf.count - 1 do
            local part = buf.parts[i]
            if part ~= nil then
                for j = 1, #part do full[#full + 1] = part[j] end
            end
        end
        self.rxChunks[f.modId] = nil
        self:_dispatchModule(f.modId, buf.mode, full)
    end
end

function NetworkSync:_dispatchModule(modId, mode, values)
    local schema = self.schemas[modId]
    if schema == nil then return end

    if mode == NetworkSync.MODE_FULL then
        local ok, err = pcall(schema.onReadState, values)
        if not ok then
            NSLogger.error("onReadState failed for '%s': %s", modId, tostring(err))
            return
        end
        self.snapshotReceived[modId] = true
        -- NS-T2: a delta held before this snapshot is OLDER than it. The server sent
        -- it before it built this FULL, and one reliable connection delivers in send
        -- order, so the snapshot already contains every change the delta carried.
        -- Applying it now would write old values over newer ones (a module whose delta
        -- replaces a header wholesale would show a stale header). Drop it.
        local pend = self.pendingDeltas[modId]
        if pend ~= nil then
            self.pendingDeltas[modId] = nil
            NSLogger.debug("dropped %d delta(s) for '%s' held before its snapshot (older than it)", #pend, modId)
        end
    else
        -- DELTA: hold until this module's FULL snapshot has been applied.
        if not self.snapshotReceived[modId] then
            local pend = self.pendingDeltas[modId] or {}
            pend[#pend + 1] = values
            self.pendingDeltas[modId] = pend
            return
        end
        if schema.onReadDelta ~= nil then
            local ok, err = pcall(schema.onReadDelta, values)
            if not ok then NSLogger.error("onReadDelta failed for '%s': %s", modId, tostring(err)) end
        else
            -- We received a delta for a module we cannot apply deltas to; the next
            -- drift-floor FULL rebaselines it.
            NSLogger.debug("delta for '%s' but no onReadDelta; waiting for drift-floor full", modId)
        end
    end
end

-- =========================================================
-- Client: request a full snapshot on join
-- =========================================================

--- Ask the server for a full snapshot.
---
--- THE RETURN IS "WE ATTEMPTED", NOT "THE SERVER GOT IT", and the caller must treat it
--- that way. A non-nil server connection is not the same thing as a connection whose
--- event table is valid: on join, `getServerConnection()` returns an object roughly a
--- quarter of a second before the join actually completes, and a send into that window
--- is rejected by the engine with "Invalid event id" while every check here passes.
---
--- The old version returned true on `serverConn ~= nil` alone and the caller latched
--- on it, which ended the handshake permanently on a request that never arrived. The
--- only trustworthy evidence is the reply; see update().
---@return boolean attempted
function NetworkSync:_sendFullSyncRequest()
    if g_client == nil then return false end
    local serverConn = g_client:getServerConnection()
    if serverConn == nil then return false end
    -- Wrapped because a rejected send raises rather than returning a status, and a
    -- doomed early attempt must not take the update loop down with it.
    local ok = pcall(function()
        serverConn:sendEvent(RealisticFarmingSyncRequestEvent.new())
    end)
    return ok
end

--- Has the server answered? ANY module snapshot applied is proof that the request
--- arrived and was served, which is the one signal that does not depend on knowing
--- whether a send succeeded.
---@return boolean answered
function NetworkSync:_fullSyncAnswered()
    for _ in pairs(self.snapshotReceived) do
        return true
    end
    return false
end

function NetworkSync:onMissionLoaded()
    -- Fresh client-side receive state so a map swap / rejoin re-baselines cleanly.
    self.rxChunks = {}
    self.snapshotReceived = {}
    self.pendingDeltas = {}
    -- A request still waiting across a mission change gets an answer, never silence.
    while #self.pendingOrder > 0 do self:_finishPending(self.pendingOrder[1], nil, "RELOAD") end
    self.pendingReplies = {}
    self.pendingOrder = {}

    if g_currentMission ~= nil and not g_currentMission:getIsServer() then
        self.needsFullSync = true
        self.joinAttempts  = 0
        self.joinTimer     = 0
    end

    -- NS-7: fresh scoped maps and, on the server, a fresh serverSession.
    if self._scopedOnMissionLoaded ~= nil then
        self:_scopedOnMissionLoaded()
    end
end

--- Mission teardown for the scoped side; the public registry is untouched.
function NetworkSync:onMissionDelete()
    if self._scopedOnMissionDelete ~= nil then
        self:_scopedOnMissionDelete()
    end
end

-- =========================================================
-- Update (driven from FSBaseMission.update)
-- =========================================================

function NetworkSync:update(dt)
    if g_currentMission == nil then
        return
    end

    if g_currentMission:getIsServer() then
        self.accumulator = self.accumulator + dt
        if self.accumulator >= NetworkSync.TICK_MS then
            self.accumulator = self.accumulator - NetworkSync.TICK_MS
            self:_broadcastDirty()
            -- NS-7: scoped subscribers on the same cadence, private route.
            if self._scopedPublishAll ~= nil then self:_scopedPublishAll() end
        end

        self.driftAccumulator = self.driftAccumulator + dt
        if self.driftAccumulator >= NetworkSync.DRIFT_FLOOR_MS then
            self.driftAccumulator = self.driftAccumulator - NetworkSync.DRIFT_FLOOR_MS
            self:_broadcastDriftFloor()
            if self._scopedDriftFloor ~= nil then self:_scopedDriftFloor() end
        end
    else
        self:_expireReplies(dt)
        -- NS-7: scoped subscription bursts and recovery run beside the public
        -- join handshake, independently of it.
        if self._scopedClientUpdate ~= nil then self:_scopedClientUpdate(dt) end
    end

    if not g_currentMission:getIsServer() and self.needsFullSync then
        -- THE HANDSHAKE ENDS WHEN THE SERVER ANSWERS, NOT WHEN WE ASK.
        --
        -- The old loop latched `fullSyncAsked` on its own send returning true, and
        -- that send returned true whenever a server connection object existed. On join
        -- the connection exists about 235 ms before the join completes, so the very
        -- first attempt fired into a connection with no valid event table, was
        -- rejected by the engine, and latched anyway. Five retries at two seconds were
        -- provisioned and none of them were ever spent.
        --
        -- What that cost is worth stating, because it is why this is graded HIGH: past
        -- the first quarter second there is no error line at all. Every companion mod
        -- simply receives nothing forever, and each one looks locally broken in its own
        -- way. Three teams chase three phantom bugs.
        if self:_fullSyncAnswered() then
            self.needsFullSync = false
            NSLogger.debug("Full sync answered after %d request(s)", self.joinAttempts)
        else
            -- The first ask now waits one interval too. The old loop fired immediately
            -- on the first update tick, which is measurably inside the window where the
            -- send cannot work, so it bought a guaranteed engine error and no sync. Two
            -- seconds is nothing against a handshake that then batches at 1 Hz.
            self.joinTimer = self.joinTimer + dt
            if self.joinTimer >= NetworkSync.JOIN_REQUEST_INTERVAL then
                self.joinTimer = 0
                self.joinAttempts = self.joinAttempts + 1
                self:_sendFullSyncRequest()
                NSLogger.debug("Full-sync request sent (attempt %d of %d)",
                    self.joinAttempts, NetworkSync.JOIN_REQUEST_MAX)

                if self.joinAttempts >= NetworkSync.JOIN_REQUEST_MAX then
                    self.needsFullSync = false
                    if next(self.schemas) == nil then
                        -- Nothing registered, so nothing to be synced and nothing wrong.
                        NSLogger.debug("Full-sync budget spent with no modules registered; nothing to sync")
                    else
                        NSLogger.warning(
                            "Full-sync request UNANSWERED after %d attempts. This client is running on " ..
                            "local state only and companion mods will read empty. The server's %.0fs " ..
                            "drift-floor rebroadcast is the remaining path to recovery.",
                            self.joinAttempts, NetworkSync.DRIFT_FLOOR_MS / 1000)
                    end
                end
            end
        end
    end
end

-- =========================================================
-- Introspection (console command)
-- =========================================================

function NetworkSync:getStatus()
    local role = "unknown"
    if g_currentMission ~= nil then
        role = g_currentMission:getIsServer() and "server" or "client"
    end
    local lines = {}
    table.insert(lines, string.format("NetworkSync v2: %d module(s), %d action(s), role=%s, tick=%dms, drift=%dms",
        #self.registerOrder, table.size and table.size(self.actions) or 0, role,
        NetworkSync.TICK_MS, NetworkSync.DRIFT_FLOOR_MS))
    for _, modId in ipairs(self.registerOrder) do
        local s = self.schemas[modId]
        table.insert(lines, string.format("  - %s (channel %s, delta=%s, dirty=%s, snapshot=%s)",
            modId, s.channel, tostring(s.onWriteDelta ~= nil),
            tostring(self.dirtyMods[modId] == true), tostring(self.snapshotReceived[modId] == true)))
    end
    for actionId, a in pairs(self.actions) do
        table.insert(lines, string.format("  action %s (adminOnly=%s, farmScoped=%s)", actionId, tostring(a.adminOnly), tostring(a.farmScoped)))
    end
    if self.getScopedStatusLines ~= nil then
        for _, line in ipairs(self:getScopedStatusLines()) do table.insert(lines, line) end
    end
    return table.concat(lines, "\n")
end

function NetworkSync:consoleCommandStatus()
    return self:getStatus()
end

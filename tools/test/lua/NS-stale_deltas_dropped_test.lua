-- NS-stale_deltas_dropped_test.lua
--
-- Audit row NS-T2. A client holds every DELTA that reaches it before its module's first
-- FULL snapshot, and used to apply those held deltas on top of the FULL. They are older
-- than the FULL (one reliable connection delivers in send order, and the server built the
-- FULL after sending them), so applying them wrote old values over newer ones: a module
-- whose delta replaces a header wholesale showed a stale header after a join.
--
-- Every row goes through the real path: the server core's markDirty/_broadcastDirty and
-- syncNow build the events, each event goes through writeStream into readStream on the
-- client core (typed stream audit), and receiveFrames dispatches into _dispatchModule.
--
--!load: src/Logger.lua, src/RealisticFarmingSyncEvent.lua, src/NetworkSync.lua

NSLogger.debug = function() end

local function group(name, fn)
  local ok, err = pcall(fn)
  if not ok then T.ok(name .. " [group raised: " .. tostring(err) .. "]", false) end
end

local function deliver(event, clientNS)
  local s = NewStream()
  event:writeStream(s, nil)
  g_networkSync = clientNS
  g_currentMission._isServer = false
  local rx = RealisticFarmingSyncEvent.emptyNew()
  StreamAudit.deliver(s, "stale_deltas clientReceive", function() rx:readStream(s, nil) end, true)
end

local function serverSend(fn)
  g_currentMission._isServer = true
  g_server = { sentEvents = {}, broadcastEvent = function(self, e) table.insert(self.sentEvents, e) end }
  fn()
  return g_server.sentEvents
end

local function sendAll(events, clientNS)
  for _, e in ipairs(events) do deliver(e, clientNS) end
end

-- A server module with one state value; the delta carries { 1, value } (replaces it).
local function serverCore(modId, state)
  local ns = NetworkSync.new()
  ns:registerModule(modId, {
    onWriteState = function() return { state.v } end,
    onReadState  = function() end,
    onWriteDelta = function() return { 1, state.v } end,
    onReadDelta  = function() end,
  })
  return ns
end

-- A client module that mirrors the value the way a wholesale-replace header does.
local function clientCore(modId, view, opts)
  opts = opts or {}
  local ns = NetworkSync.new()
  ns:registerModule(modId, {
    onWriteState = function() return {} end,
    onReadState  = function(arr)
      view.fulls = (view.fulls or 0) + 1
      if opts.failFull and view.fulls <= opts.failFull then error("boom") end
      view.v = arr[1]
    end,
  })
  -- (not `a and nil or f`: that idiom always yields f)
  if not opts.noDelta then
    ns.schemas[modId].onReadDelta = function(pairs)
      view.deltas = (view.deltas or 0) + 1
      view.v = pairs[2]
    end
  end
  return ns
end

group("S1 stale delta held before the FULL does not overwrite it", function()
  local state = { v = 5 }
  local nsS = serverCore("StaleA", state)
  local view = {}
  local nsC = clientCore("StaleA", view)
  sendAll(serverSend(function() nsS:markDirty("StaleA"); nsS:_broadcastDirty() end), nsC)  -- delta {1,5}
  T.eq("S1: delta held, nothing applied yet", view.v, nil)
  state.v = 7
  sendAll(serverSend(function() nsS:syncNow("StaleA") end), nsC)                           -- FULL {7}
  T.eq("S1: client shows the FULL value, not the older delta", view.v, 7)
  T.eq("S1: the older delta was never applied", view.deltas or 0, 0)
  T.eq("S1: held deltas cleared", nsC.pendingDeltas["StaleA"], nil)
end)

group("S2 several held deltas are all dropped", function()
  local state = { v = 1 }
  local nsS = serverCore("StaleB", state)
  local view = {}
  local nsC = clientCore("StaleB", view)
  for i = 1, 3 do
    state.v = i
    sendAll(serverSend(function() nsS:markDirty("StaleB"); nsS:_broadcastDirty() end), nsC)
  end
  T.eq("S2: three held", #(nsC.pendingDeltas["StaleB"] or {}), 3)
  state.v = 10
  sendAll(serverSend(function() nsS:syncNow("StaleB") end), nsC)
  T.eq("S2: FULL value stands", view.v, 10)
  T.eq("S2: none applied", view.deltas or 0, 0)
end)

group("S3 a delta after the FULL is still applied", function()
  local state = { v = 2 }
  local nsS = serverCore("StaleC", state)
  local view = {}
  local nsC = clientCore("StaleC", view)
  sendAll(serverSend(function() nsS:syncNow("StaleC") end), nsC)
  state.v = 9
  sendAll(serverSend(function() nsS:markDirty("StaleC"); nsS:_broadcastDirty() end), nsC)
  T.eq("S3: later delta applied", view.v, 9)
  T.eq("S3: exactly one delta", view.deltas, 1)
end)

group("S4 a delta held for one module survives another module's FULL", function()
  local sa, sb = { v = 1 }, { v = 2 }
  local nsS = NetworkSync.new()
  for _, m in ipairs({ { "StaleD1", sa }, { "StaleD2", sb } }) do
    local st = m[2]
    nsS:registerModule(m[1], {
      onWriteState = function() return { st.v } end, onReadState = function() end,
      onWriteDelta = function() return { 1, st.v } end, onReadDelta = function() end })
  end
  local v1, v2 = {}, {}
  local nsC = NetworkSync.new()
  for _, m in ipairs({ { "StaleD1", v1 }, { "StaleD2", v2 } }) do
    local view = m[2]
    nsC:registerModule(m[1], { onWriteState = function() return {} end,
      onReadState = function(a) view.v = a[1] end, onReadDelta = function(p) view.v = p[2]; view.d = (view.d or 0) + 1 end })
  end
  sendAll(serverSend(function() nsS:markDirty("StaleD1"); nsS:markDirty("StaleD2"); nsS:_broadcastDirty() end), nsC)  -- a delta for each held
  T.eq("S4: both held", #(nsC.pendingDeltas["StaleD1"] or {}) + #(nsC.pendingDeltas["StaleD2"] or {}), 2)
  sendAll(serverSend(function() nsS:syncNow("StaleD1") end), nsC)                           -- FULL for D1 only
  T.eq("S4: D1 has its FULL", v1.v, 1)
  T.eq("S4: D1's own older delta dropped", v1.d or 0, 0)
  T.eq("S4: D2's delta is still held", #(nsC.pendingDeltas["StaleD2"] or {}), 1)
  sb.v = 4
  sendAll(serverSend(function() nsS:syncNow("StaleD2") end), nsC)
  T.eq("S4: D2 FULL stands", v2.v, 4)
  T.eq("S4: D2's older delta dropped", v2.d or 0, 0)
end)

group("S5 a FULL whose read fails keeps the held deltas for the next FULL", function()
  local state = { v = 3 }
  local nsS = serverCore("StaleE", state)
  local view = {}
  local nsC = clientCore("StaleE", view, { failFull = 1 })
  sendAll(serverSend(function() nsS:markDirty("StaleE"); nsS:_broadcastDirty() end), nsC)
  sendAll(serverSend(function() nsS:syncNow("StaleE") end), nsC)   -- onReadState raises
  T.ok("S5: snapshot not marked", nsC.snapshotReceived["StaleE"] ~= true)
  T.eq("S5: delta still held", #(nsC.pendingDeltas["StaleE"] or {}), 1)
  state.v = 8
  sendAll(serverSend(function() nsS:syncNow("StaleE") end), nsC)   -- good FULL
  T.eq("S5: good FULL stands", view.v, 8)
  T.eq("S5: delta never applied", view.deltas or 0, 0)
end)

group("S6 a module with no onReadDelta takes the FULL without error", function()
  local state = { v = 6 }
  local nsS = serverCore("StaleF", state)
  local view = {}
  local nsC = clientCore("StaleF", view, { noDelta = true })
  sendAll(serverSend(function() nsS:markDirty("StaleF"); nsS:_broadcastDirty() end), nsC)
  sendAll(serverSend(function() nsS:syncNow("StaleF") end), nsC)
  T.eq("S6: FULL applied", view.v, 6)
  T.eq("S6: nothing held", nsC.pendingDeltas["StaleF"], nil)
  T.ok("S6: the module really has no onReadDelta", nsC.schemas["StaleF"].onReadDelta == nil)
end)

group("S7 a chunked FULL drops the held delta and applies once", function()
  local big = {}
  for i = 1, 5000 do big[i] = i end
  local nsS = NetworkSync.new()
  nsS:registerModule("StaleG", { onWriteState = function() return big end, onReadState = function() end,
    onWriteDelta = function() return { 1, -1 } end, onReadDelta = function() end })
  local fulls, deltas = 0, 0
  local nsC = NetworkSync.new()
  nsC:registerModule("StaleG", { onWriteState = function() return {} end,
    onReadState = function() fulls = fulls + 1 end, onReadDelta = function() deltas = deltas + 1 end })
  sendAll(serverSend(function() nsS:markDirty("StaleG"); nsS:_broadcastDirty() end), nsC)
  local events = serverSend(function() nsS:syncNow("StaleG") end)
  T.ok("S7: FULL is several events", #events > 1)
  sendAll(events, nsC)
  T.eq("S7: FULL applied once", fulls, 1)
  T.eq("S7: held delta dropped", deltas, 0)
end)

group("S8 a drift-floor FULL after the snapshot changes nothing else", function()
  local state = { v = 1 }
  local nsS = serverCore("StaleH", state)
  local view = {}
  local nsC = clientCore("StaleH", view)
  sendAll(serverSend(function() nsS:syncNow("StaleH") end), nsC)
  state.v = 2
  sendAll(serverSend(function() nsS:_broadcastDriftFloor() end), nsC)
  T.eq("S8: drift-floor FULL applied", view.v, 2)
  T.eq("S8: no delta ever applied", view.deltas or 0, 0)
end)

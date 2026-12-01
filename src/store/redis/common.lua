local hash, index, ready = KEYS[1], KEYS[2], KEYS[3]
local inbox_field_tag = 'e'
-- Bound RESP framing and addressing for queue row replies and CAS deltas.
local row_overhead = 112
local max_reply_bytes = 1024 * 1024 * 1024 - 1

-- Hex SHA-1 is an additional server-side corruption witness. SHA-256
-- remains the frame digest checked by Rust whenever it reads a body.
local witness_tag = 'w'
local witness_len = 40
local completion_hash_limit = 4 * 1024 * 1024
local function queue_witness_len(length)
    -- A frame above the cap is verified by the client.
    return length + row_overhead <= completion_hash_limit and witness_len or 0
end

local function queue_witness(scope_digest, sequence, body)
    -- Fixed-width address and content digests avoid copying the large frame.
    return redis.sha1hex(scope_digest .. sequence .. redis.sha1hex(body))
end

local function namespace_counts()
    local count, ready_count = redis.call('ZCARD', index), redis.call('ZCARD', ready)
    -- A missing ready count or deadline field cannot hide ready work.
    local has_records = count > 0
    local count_field = has_records and tostring(ready_count)
    if ready_count > count
        or redis.call('HLEN', hash) ~= 6 * count + ready_count + (has_records and 1 or 0)
        or redis.call('HSTRLEN', hash, '') ~= (has_records and #count_field or 0)
        or redis.call('HGET', hash, '') ~= count_field then return nil end
    return count, ready_count
end

local function has_ttl(key)
    return redis.call('PTTL', key) >= 0
end

local function queue_key(scope)
    return hash .. ':queue:' .. scope
end

local function queue_order_key(scope)
    return hash .. ':queue-order:' .. scope
end

local function queue_shape(scope, present)
    local key, order, field = queue_key(scope), queue_order_key(scope), 'q' .. scope
    if has_ttl(key) or has_ttl(order) then return nil end
    -- One zero-score big-endian member per body/digest pair.
    local count = redis.call('ZCARD', order)
    if redis.call('HLEN', key) ~= 2 * count
        or (count ~= 0 and redis.call('ZCOUNT', order, 0, 0) ~= count) then return nil end
    if not present then
        if count == 0 and redis.call('HEXISTS', hash, field) == 0 then return 0, 0 end
        return nil
    end
    if redis.call('HSTRLEN', hash, field) > 24 then return nil end
    local summary = redis.call('HGET', hash, field)
    if not summary then return nil end
    local raw_count, raw_size = string.match(summary, '^(%d+):(%d+)$')
    local size = tonumber(raw_size)
    if not size or tonumber(raw_count) ~= count or size > max_reply_bytes
        or (count == 0 and size ~= 0) or size < count * row_overhead
        or summary ~= tostring(count) .. ':' .. tostring(size) then return nil end
    return size, count, summary
end

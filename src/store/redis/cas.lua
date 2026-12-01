local mode, write_deadline, not_before, scope = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local full, install, state_only = mode == 'full', mode == 'install', mode == 'state'
local all_bodies = full or install
local state_inbox, inbox_lease = mode == 'state_inbox', mode == 'inbox_lease'
local state_handoff = mode == 'state_handoff'
local writes_state = all_bodies or state_only or state_inbox or state_handoff
local complete = mode == 'complete'
local writes_inbox = all_bodies or mode == 'inbox' or state_inbox or complete
local handoff_only = mode == 'handoff'
local writes_handoff = all_bodies or handoff_only or state_handoff
local tracks_ready = writes_inbox or inbox_lease or writes_handoff
local expected = ARGV[5] ~= '' and ARGV[5]
local expected_control, next_version, next_control = ARGV[6], ARGV[7], ARGV[8]
local next_state, next_inbox, next_handoff, deadline, bulk_limit, payload_limit, digest_len
local expected_deadline, prior_handoff, queue_start
local prior_metadata, prior_summary
local patch
local first = 9
if writes_inbox then
    prior_metadata, prior_summary = ARGV[9], ARGV[10]
    first = 11
end
if all_bodies then
    bulk_limit, payload_limit, digest_len, expected_deadline, deadline = unpack(ARGV, first, first + 4)
    local body_start = first + 5
    if install then
        prior_handoff = ARGV[body_start]
        body_start = body_start + 1
    end
    next_state, next_inbox, next_handoff = unpack(ARGV, body_start, body_start + 2)
    queue_start = body_start + 3
elseif writes_inbox then
    bulk_limit, payload_limit, digest_len, expected_deadline, deadline = unpack(ARGV, first, first + 4)
    local body_start = first + 5
    if state_inbox then
        next_state = ARGV[body_start]
        body_start = body_start + 1
    end
    next_inbox, queue_start = ARGV[body_start], body_start + 1
    if complete then
        patch = ARGV[queue_start]
        if not patch or (#patch ~= 0 and #patch ~= 12 and #patch ~= 24) then return -1 end
        queue_start = queue_start + 1
    end
elseif writes_handoff then
    bulk_limit, payload_limit, digest_len, expected_deadline, deadline = unpack(ARGV, 9, 13)
    prior_handoff = ARGV[14]
    if state_handoff then
        next_state, next_handoff = ARGV[15], ARGV[16]
    else
        next_handoff = ARGV[15]
    end
elseif state_only then
    bulk_limit, payload_limit, digest_len, next_state = unpack(ARGV, 9)
elseif inbox_lease then
    expected_deadline, deadline = unpack(ARGV, 9)
elseif mode ~= 'lease' then
    return -1
end
local v, c = 'v' .. scope, 'c' .. scope
if has_ttl(hash) or has_ttl(index) or has_ttl(ready) then return -1 end
local control_len = redis.call('HSTRLEN', hash, c)
if redis.call('HSTRLEN', hash, v) > 20
    or (control_len ~= 0 and control_len ~= #next_control) then return -1 end
local current = redis.call('HMGET', hash, v, c)
local version, control = current[1], current[2]
local score = redis.call('ZSCORE', index, scope)

if version then
    local len = #version
    -- Validate and compare decimal u64s as strings, not 53-bit Lua numbers.
    if len > 20 or not string.match(version, '^[0-9]+$')
        or (len > 1 and string.sub(version, 1, 1) == '0')
        or (len == 20 and version > '18446744073709551615')
        or not control or #control ~= #next_control
        or (score ~= '0' and score ~= '-0') then return -1 end
    -- A definite revision miss needs neither fragment metadata nor the
    -- namespace's ready counters. The control header is still validated.
    if version ~= expected then return 0 end
elseif control or score then
    return -1
end

local s, i, h, state, inbox, handoff, queue_size, queue_count, summary
local r = tracks_ready and 'r' .. scope
if writes_state or writes_inbox or writes_handoff then
    s, i, h = 's' .. scope, inbox_field_tag .. scope, 'h' .. scope
    if not version and (redis.call('HEXISTS', hash, s) ~= 0
        or redis.call('HEXISTS', hash, i) ~= 0
        or redis.call('HEXISTS', hash, h) ~= 0) then return -1 end
end

if state_only and not version and redis.call('HEXISTS', hash, 'r' .. scope) ~= 0 then
    return -1
end

local previous, previous_member, ready_count
if tracks_ready then
    local count
    count, ready_count = namespace_counts()
    if not count then return -1 end
    local length = redis.call('HSTRLEN', hash, r)
    if length ~= 0 and length ~= 8 then return -1 end
    previous = redis.call('HGET', hash, r)
    if previous then
        if not version or #previous ~= 8 then return -1 end
        previous_member = previous .. scope
        local old_score = redis.call('ZSCORE', ready, previous_member)
        if old_score ~= '0' and old_score ~= '-0' then return -1 end
    end
end
if version ~= expected then return 0 end
if version and control ~= expected_control then
    -- Lua cannot validate the SHA-256 of unmatched control. Return the
    -- bounded row from this snapshot to distinguish a conflict from corruption.
    if tracks_ready then return {version, control, previous} end
    return {version, control}
end

local function time_rejection()
    if not_before == '' and write_deadline == '' then return nil end
    -- Compare canonical decimal u64s without Lua's 53-bit numeric limit.
    local time = redis.call('TIME')
    local millis = math.floor(tonumber(time[2]) / 1000)
    local now = time[1] == '0' and tostring(millis) or time[1] .. string.format('%03d', millis)
    if not_before ~= '' and (#now < #not_before or (#now == #not_before and now < not_before)) then
        return not_before
    end
    if write_deadline ~= '' and (#now > #write_deadline or (#now == #write_deadline and now >= write_deadline)) then
        return -3
    end
end

if complete then
    -- The matched lease may have expired while the request was queued.
    local rejection = time_rejection()
    if rejection then return rejection end
end

if writes_state or writes_inbox or writes_handoff or inbox_lease then
    queue_size, queue_count, summary = queue_shape(scope, version)
    if not queue_size then return -1 end
end
if version and (writes_state or writes_inbox or writes_handoff) then
    local bulk, digest = tonumber(bulk_limit), tonumber(digest_len)
    state = redis.call('HSTRLEN', hash, s)
    inbox = redis.call('HSTRLEN', hash, i)
    handoff = redis.call('HSTRLEN', hash, h)
    -- Check the stored shape separately from the replacement's write budget.
    if state <= digest or inbox <= digest or handoff <= digest
        or state > bulk or inbox > bulk or handoff > bulk
        or state + inbox + handoff + queue_size >= 2 * bulk then return -1 end
end
local source
local retained_bytes = 0
if writes_inbox and version then
    if summary ~= prior_summary then return -1 end
    local prior = redis.call('HGET', hash, i)
    if redis.sha1hex(prior) ~= prior_metadata then return -1 end
    if patch and #patch ~= 0 then
        local last_source, last_target = 0, 0
        for at = 1, #patch, 12 do
            local first, last, target = struct.unpack('<I4I4I4', patch, at)
            if first < last_source or first >= last or last > #prior
                or target < last_target or target > #next_inbox then return -1 end
            last_source, last_target = last, target
            retained_bytes = retained_bytes + last - first
        end
        source = prior
    end
end

local next_member, old_member, next_count
if tracks_ready then
    -- Only matched control describes the deadline that must already be stored.
    local old_deadline = previous or ''
    if version and old_deadline ~= expected_deadline then return -1 end
    if old_deadline ~= deadline then
        old_member = previous_member
        if deadline ~= '' then
            if #deadline ~= 8 then return -1 end
            next_member = deadline .. scope
            if redis.call('ZSCORE', ready, next_member) then return -1 end
        end
    end
    local delta = (next_member and 1 or 0) - (old_member and 1 or 0)
    if not version or delta ~= 0 then next_count = tostring(ready_count + delta) end
end

-- The ordinary update checks the candidate without replacing the existing
-- field. Dedicated modes compare the prior snapshot, even with no write bodies.
local preserves_handoff = full and version
local handoff_guard = prior_handoff or (preserves_handoff and next_handoff)
if handoff_guard and (handoff ~= #handoff_guard
    or redis.call('HGET', hash, h) ~= handoff_guard) then
    return prior_handoff and -5 or -4
end

-- Locally oversized proposals send only their guards.
if writes_state and not next_state or writes_inbox and not next_inbox
    or writes_handoff and not next_handoff then return -2 end
if next_inbox and #next_inbox + retained_bytes > tonumber(bulk_limit) then return -2 end
-- Validate the entire delta before any mutation. The CAS rechecks the
-- ordered membership, length and digest of each changed row.
local queue, order, next_summary, write_row
local digest = tonumber(digest_len)
if writes_inbox then
    if (#ARGV - queue_start + 1) % 3 ~= 0 then return -1 end
    queue, order = queue_key(scope), queue_order_key(scope)
    local insert_row, remove_row
    local bulk = tonumber(bulk_limit)
    local seen = {}
    for n = queue_start, #ARGV, 3 do
        local sequence, guard, body = ARGV[n], ARGV[n+1], ARGV[n+2]
        if #sequence ~= 8 or seen[sequence] then return -1 end
        seen[sequence] = true
        local descriptor = witness_tag .. sequence
        local score = redis.call('ZSCORE', order, sequence)
        if guard == '' then
            if #body == 0 or score or redis.call('HEXISTS', queue, sequence) ~= 0
                or redis.call('HEXISTS', queue, descriptor) ~= 0 then return -1 end
            insert_row = sequence
            queue_count = queue_count + 1
        else
            local length = redis.call('HSTRLEN', queue, sequence)
            if (score ~= '0' and score ~= '-0')
                or #guard ~= 4 + digest or length <= digest or length > bulk then return -1 end
            local a, b, c, d = string.byte(guard, 1, 4)
            local expected_digest = string.sub(guard, 5)
            if length ~= ((a * 256 + b) * 256 + c) * 256 + d
                or redis.call('HSTRLEN', queue, descriptor) ~= digest + queue_witness_len(length)
                or string.sub(redis.call('HGET', queue, descriptor), 1, digest)
                    ~= expected_digest
                or string.sub(redis.call('HGET', queue, sequence), 1, digest)
                    ~= expected_digest then return -1 end
            queue_size = queue_size - length - row_overhead
            if #body == 0 then
                queue_count = queue_count - 1
                remove_row = sequence
            end
        end
        if #body ~= 0 then
            if #body <= digest or #body > bulk then return -2 end
            queue_size = queue_size + #body + row_overhead
            write_row = sequence
        end
    end
    -- ACL selectors can authorize the hash and sorted set independently.
    if write_row and not redis.acl_check_cmd('HSET', queue, write_row, '')
        or insert_row and not redis.acl_check_cmd('ZADD', order, 0, insert_row)
        or remove_row and (not redis.acl_check_cmd('HDEL', queue, remove_row)
            or not redis.acl_check_cmd('ZREM', order, remove_row)) then
        return redis.error_reply('NOPERM Uigram queue mutation is not permitted')
    end
    if queue_size < queue_count * row_overhead then return -1 end
    next_summary = tostring(queue_count) .. ':' .. tostring(queue_size)
end
if payload_limit then
    local state_len = next_state and #next_state or state
    local inbox_len = next_inbox and #next_inbox + retained_bytes or inbox
    local handoff_len = next_handoff and #next_handoff or handoff
    if state_len + inbox_len + handoff_len + queue_size > tonumber(payload_limit) then return -2 end
end

-- Lua excludes interleaving, but does not roll back on error. The reads
-- checked the keys' types and exact members; write arguments are fixed and
-- every command after the first HSET has its ACL checked before writing.
-- Redis checks maxmemory and write availability before the first write;
-- effects are propagated together to replicas/AOF.
local remove_deadline = old_member and not next_member
if not version and not redis.acl_check_cmd('ZADD', index, 0, scope)
    or old_member and not redis.acl_check_cmd('ZREM', ready, old_member)
    or next_member and not redis.acl_check_cmd('ZADD', ready, 0, next_member)
    or remove_deadline and not redis.acl_check_cmd('HDEL', hash, r) then
    return redis.error_reply('NOPERM Uigram index mutation is not permitted')
end
local descriptors
if write_row then
    -- Stage checksums before sampling the write deadline or mutating keys.
    local scope_digest
    descriptors = {}
    for n = queue_start, #ARGV, 3 do
        local body = ARGV[n+2]
        if #body > 0 then
            local descriptor = string.sub(body, 1, digest)
            if queue_witness_len(#body) > 0 then
                scope_digest = scope_digest or redis.sha1hex(scope)
                descriptor = descriptor .. queue_witness(scope_digest, ARGV[n], body)
            end
            descriptors[n] = descriptor
        end
    end
end
if source then
    -- Use the immutable schedule bytes from the matched snapshot. Account
    -- for the full value above, and finish assembling it before any write.
    local chunks, cursor = {}, 0
    for at = 1, #patch, 12 do
        local first, last, target = struct.unpack('<I4I4I4', patch, at)
        chunks[#chunks+1] = string.sub(next_inbox, cursor + 1, target)
        chunks[#chunks+1] = string.sub(source, first + 1, last)
        cursor = target
    end
    chunks[#chunks+1] = string.sub(next_inbox, cursor + 1)
    next_inbox = table.concat(chunks)
end
local rejection = time_rejection()
if rejection then return rejection end
if state_only then
    redis.call('HSET', hash, v, next_version, c, next_control, s, next_state)
elseif tracks_ready then
    local fields = {v, next_version, c, next_control}
    if writes_state then fields[#fields+1], fields[#fields+2] = s, next_state end
    if writes_inbox then
        fields[#fields+1], fields[#fields+2] = i, next_inbox
        fields[#fields+1], fields[#fields+2] = 'q' .. scope, next_summary
    end
    if writes_handoff and not preserves_handoff then fields[#fields+1], fields[#fields+2] = h, next_handoff end
    if next_member then fields[#fields+1], fields[#fields+2] = r, deadline end
    if next_count then fields[#fields+1], fields[#fields+2] = '', next_count end
    redis.call('HSET', hash, unpack(fields))
    if writes_inbox then
        for n = queue_start, #ARGV, 3 do
            local sequence, guard, body = ARGV[n], ARGV[n+1], ARGV[n+2]
            if #body == 0 then
                redis.call('HDEL', queue, sequence, witness_tag .. sequence)
                redis.call('ZREM', order, sequence)
            else
                redis.call('HSET', queue, sequence, body, witness_tag .. sequence, descriptors[n])
                if guard == '' then redis.call('ZADD', order, 0, sequence) end
            end
        end
    end
    if not version then redis.call('ZADD', index, 0, scope) end
    if remove_deadline then redis.call('HDEL', hash, r) end
    if old_member then redis.call('ZREM', ready, old_member) end
    if next_member then redis.call('ZADD', ready, 0, next_member) end
else
    redis.call('HSET', hash, v, next_version, c, next_control)
end
return 1

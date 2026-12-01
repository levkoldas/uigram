local mode = ARGV[1]
local scope_limit, control_len, bulk_limit, digest_len =
    tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])
local function bad_row()
    return redis.error_reply('UIGRAM_CORRUPT inconsistent record fields')
end

if has_ttl(hash) or has_ttl(index) or has_ttl(ready) then return bad_row() end

local function ready_deadline(scope, deadline, present)
    if not deadline then return false end
    if not present or #deadline ~= 8 then return nil end
    local score = redis.call('ZSCORE', ready, deadline .. scope)
    if score ~= '0' and score ~= '-0' then return nil end
    return deadline
end

-- Both operands are eight big-endian bytes; Lua's string ordering is locale-dependent.
local function expiry_elapsed(control, start, cutoff)
    for n = 1, 8 do
        local expiry_byte, cutoff_byte = string.byte(control, start + n - 1), string.byte(cutoff, n)
        if expiry_byte ~= cutoff_byte then return expiry_byte < cutoff_byte end
    end
    return true
end

local function payload_lengths(s, i, h, queue_size)
    if not queue_size then return nil end
    local state = redis.call('HSTRLEN', hash, s)
    local inbox = redis.call('HSTRLEN', hash, i)
    local handoff = redis.call('HSTRLEN', hash, h)
    if state <= digest_len or inbox <= digest_len or handoff <= digest_len
        or state > bulk_limit or inbox > bulk_limit or handoff > bulk_limit
        or state + inbox + handoff + queue_size > max_reply_bytes - 512 then return nil end
    return state, inbox + queue_size, handoff
end

local function frame_digest_matches(body, descriptor)
    return string.sub(body, 1, digest_len) == string.sub(descriptor, 1, digest_len)
end

local function queue_body(queue, sequence, descriptor)
    local body = redis.call('HGET', queue, sequence)
    if not frame_digest_matches(body, descriptor) then return nil end
    return body
end

-- The caller has already measured both fields in this atomic script.
local function measured_body(queue, sequence, field)
    local pair = redis.call('HMGET', queue, sequence, field)
    if not frame_digest_matches(pair[1], pair[2]) then return nil end
    return pair[1]
end

local queue_page_rows = 128

local function queue_row_length(queue, sequence, field)
    if #sequence ~= 8 then return nil end
    local length = redis.call('HSTRLEN', queue, sequence)
    if length <= digest_len or length > bulk_limit
        or redis.call('HSTRLEN', queue, field) ~= digest_len + queue_witness_len(length) then return nil end
    return length
end

local function queue_page_size(queue, members, first, remaining)
    local bytes = 0
    for n = first, #members do
        local sequence = members[n]
        local length = queue_row_length(queue, sequence, witness_tag .. sequence)
        if not length then return nil end
        bytes = bytes + length + row_overhead
        if bytes > remaining then return nil end
    end
    return bytes
end

-- Measure the selected window before fetching any values. Redis scripts
-- run atomically, so the lengths also bound the batched HMGET reply.
local function verify_queue_page(scope, queue, members, first, remaining, allow_oversized)
    local fields, used, last = nil, 0, members[first - 1]
    for n = first, #members do
        local sequence = members[n]
        local field = witness_tag .. sequence
        local length = queue_row_length(queue, sequence, field)
        if not length then return nil end
        local bytes = length + row_overhead
        if bytes + used > completion_hash_limit and (fields or not allow_oversized) then break end
        if bytes > remaining - used then return nil end
        if bytes > completion_hash_limit then
            -- The binary SHA-256 frame is still verified by Rust. Do not
            -- build a multi-row reply or SHA-1 hash an oversized frame.
            local body = measured_body(queue, sequence, field)
            if not body then return nil end
            return 1, sequence, body, bytes
        end
        fields = fields or {}
        local end_of_fields = #fields
        fields[end_of_fields + 1], fields[end_of_fields + 2] = sequence, field
        used, last = used + bytes, sequence
    end
    if not fields then return 0, last, false, 0 end
    local rows = redis.call('HMGET', queue, unpack(fields))
    local scope_digest = redis.sha1hex(scope)
    for n = 1, #fields, 2 do
        local body, descriptor = rows[n], rows[n + 1]
        if not frame_digest_matches(body, descriptor)
            or queue_witness(scope_digest, fields[n], body) ~= string.sub(descriptor, digest_len + 1) then
            return nil
        end
    end
    return #fields / 2, last, false, used
end

local function queue_tail(complete)
    local scope, version, control, summary, checked, after, remaining = unpack(ARGV, 6, 12)
    checked, remaining = tonumber(checked), tonumber(remaining)
    if #scope == 0 or #scope > scope_limit or not checked or not remaining or #after ~= 8 then return bad_row() end
    local v, c = 'v' .. scope, 'c' .. scope
    local control_size = redis.call('HSTRLEN', hash, c)
    if redis.call('HSTRLEN', hash, v) > 20
        or (control_size ~= 0 and control_size ~= control_len) then return bad_row() end
    local snapshot = redis.call('HMGET', hash, v, c)
    if snapshot[1] ~= version then return 0 end
    if snapshot[2] ~= control then return bad_row() end
    -- Completion must refresh control if the lease expired between pages.
    if complete and expiry_elapsed(control, tonumber(ARGV[13]), ARGV[14]) then return 0 end
    local size, count, current = queue_shape(scope, true)
    if not size or current ~= summary or checked < (complete and 2 or 1) or checked >= count
        or remaining <= 0 or remaining >= size then return bad_row() end
    local order = queue_order_key(scope)
    local stop = math.min(checked + queue_page_rows, count) - 1
    local members = redis.call('ZRANGE', order, checked - 1, stop)
    if members[1] ~= after or #members ~= stop - checked + 2 then return bad_row() end
    if not complete then
        local used = queue_page_size(queue_key(scope), members, 2, remaining)
        if not used then return bad_row() end
        return {#members - 1, members[#members], false, used}
    end
    local processed, last, body, used = verify_queue_page(
        scope, queue_key(scope), members, 2, remaining, true)
    if not processed then return bad_row() end
    return {processed, last, body, used}
end

local function completion_payload(scope, metadata, shape)
    local size, count, summary = unpack(shape)
    local queue, order = queue_key(scope), queue_order_key(scope)
    local checked = math.min(count, 2)
    local selected = math.min(count, 2 + queue_page_rows)
    local members = redis.call('ZRANGE', order, 0, selected - 1)
    if #members ~= selected then return nil end
    local prefix, used, after = {}, 0, false
    for n = 1, checked do
        local sequence = members[n]
        local field = witness_tag .. sequence
        local length = queue_row_length(queue, sequence, field)
        if not length then return nil end
        used = used + length + row_overhead
        if used > size then return nil end
        local body = measured_body(queue, sequence, field)
        if not body then return nil end
        prefix[n], after = {sequence, body}, sequence
    end
    local remaining = size - used
    if checked < count then
        -- Use the first hash window here to avoid another round trip for
        -- ordinary queues. Big individual frames are fetched on their own.
        local processed, last, _, bytes =
            verify_queue_page(scope, queue, members, checked + 1, remaining, false)
        if not processed then return nil end
        checked, after, remaining = checked + processed, last, remaining - bytes
    end
    local last = members[count] or false
    if selected < count then last = redis.call('ZRANGE', order, -1, -1)[1] end
    if count > 0 and (not last or #last ~= 8) then return nil end
    if (checked == count) ~= (remaining == 0) then return nil end
    return {metadata, prefix, redis.sha1hex(metadata), summary, count, last, checked, after, remaining}
end

local function head_payload(scope, metadata, shape)
    local total = #metadata
    local fixed, head_at, core_at, kind_at =
        tonumber(ARGV[14]), tonumber(ARGV[15]), tonumber(ARGV[16]), tonumber(ARGV[17])
    if total < fixed then return nil end
    local head = struct.unpack('<I4', metadata, head_at)
    local core = struct.unpack('<I4', metadata, core_at)
    if head < fixed or core < head or core > total then return nil end
    local prefix = string.byte(metadata, kind_at) == 1 and core or head
    local size, count, summary = unpack(shape)
    if count == 0 then return nil end
    local queue, order = queue_key(scope), queue_order_key(scope)
    local checked = math.min(count, queue_page_rows)
    local members = redis.call('ZRANGE', order, 0, checked - 1)
    if #members ~= checked then return nil end
    local used = queue_page_size(queue, members, 1, size)
    if not used or (checked == count) ~= (used == size) then return nil end
    local after = members[checked]
    local last = checked == count and after or redis.call('ZRANGE', order, -1, -1)[1]
    if not last or #last ~= 8 then return nil end
    local first = members[1]
    local body = measured_body(queue, first, witness_tag .. first)
    if not body then return nil end
    return {string.sub(metadata, 1, prefix), total, {first, body}, summary, count, last, checked, after, size - used}
end

local function inbox_payload(scope, metadata, shape, observe)
    local size, count, summary = unpack(shape)
    local queue, order = queue_key(scope), queue_order_key(scope)
    local total = 0
    local sequences, fields = {}, {}
    -- Equal scores make Redis rank exact unsigned sequence order. Range by
    -- rank to avoid offset scans; fetch at most one page of members at a time.
    for start = 0, count - 1, queue_page_rows do
        local stop = math.min(start + queue_page_rows, count) - 1
        local members = redis.call('ZRANGE', order, start, stop)
        if #members ~= stop - start + 1 then return nil end
        for n, sequence in ipairs(members) do
            local field = witness_tag .. sequence
            local length = queue_row_length(queue, sequence, field)
            if not length then return nil end
            total = total + length + row_overhead
            if total > size then return nil end
            fields[n] = field
            if observe then sequences[start + n] = {sequence, length} end
        end
        local descriptors = redis.call('HMGET', queue, unpack(fields, 1, #members))
        for n, sequence in ipairs(members) do
            local descriptor = descriptors[n]
            if observe then
                sequences[start + n][3] = string.sub(descriptor, 1, digest_len)
            else
                -- Keep the temporary Redis reply bounded by one body even
                -- when a page contains multiple large payloads.
                local body = queue_body(queue, sequence, descriptor)
                if not body then return nil end
                sequences[start + n] = {sequence, body}
            end
        end
    end
    if total ~= size then return nil end
    if summary then return {metadata, sequences, redis.sha1hex(metadata), summary} end
    return {metadata, sequences}
end

local function rows(scopes, projection, copies, reply_limit, indexed_members, known_version)
    local fields = {}
    local probe = projection == 'probe'
    local control_width = probe and 3 or 2
    for n, scope in ipairs(scopes) do
        if #scope == 0 or #scope > scope_limit then return bad_row() end
        local v, c = 'v' .. scope, 'c' .. scope
        local length = redis.call('HSTRLEN', hash, c)
        if redis.call('HSTRLEN', hash, v) > 20
            or (length ~= 0 and length ~= control_len) then return bad_row() end
        local head = (n - 1) * control_width
        fields[head+1], fields[head+2] = v, c
        if probe then
            -- Fetch the small deadline alongside its control, after bounding
            -- its length. Probes never materialize any record fragments.
            local r = 'r' .. scope
            local deadline_len = redis.call('HSTRLEN', hash, r)
            if deadline_len ~= 0 and deadline_len ~= 8 then return bad_row() end
            fields[head+3] = r
        end
    end
    local controls = redis.call('HMGET', hash, unpack(fields))
    local scores = redis.call('ZMSCORE', index, unpack(scopes))
    local result = {}
    for n, scope in ipairs(scopes) do
        local head = (n - 1) * control_width
        local version, control, score = controls[head+1], controls[head+2], scores[n]
        if version then
            if version == '' or not control or #control ~= control_len
                or (score ~= '0' and score ~= '-0') then return bad_row() end
        elseif control or score then
            return bad_row()
        end
        if probe then
            if not version then return bad_row() end
            local deadline, member = controls[head+3], indexed_members[n]
            if member then
                -- The member came from the work index in this same script.
                if deadline ~= string.sub(member, 1, 8) then return bad_row() end
            else
                deadline = ready_deadline(scope, deadline, true)
                if deadline == nil then return bad_row() end
            end
            if not payload_lengths('s' .. scope, inbox_field_tag .. scope, 'h' .. scope,
                queue_shape(scope, true)) then
                return bad_row()
            end
            result[n] = {version, control, deadline}
        else
            result[n] = {version, control}
        end
    end
    -- Compare the exact unsigned decimal representation, never Lua numbers.
    if probe or projection == 'control' or (known_version and (result[1][1] or '') == known_version) then
        return result
    end

    local observe = projection == 'observe'
    local complete = projection == 'inbox_completion'
    if observe then
        local scope, row = scopes[1], result[1]
        if row[1] then
            local version = row[1]
            local len = #version
            if not string.match(version, '^[0-9]+$')
                or (len > 1 and string.sub(version, 1, 1) == '0')
                or (len == 20 and version > '18446744073709551615') then return bad_row() end
        end
        if row[1] ~= ARGV[7] then return 0 end
        if not namespace_counts() then return bad_row() end
        if row[2] ~= ARGV[8] then
            local r = 'r' .. scope
            local len = redis.call('HSTRLEN', hash, r)
            if len ~= 0 and len ~= 8 then return bad_row() end
            local deadline = ready_deadline(scope, redis.call('HGET', hash, r), true)
            if deadline == nil then return bad_row() end
            return {row[1], row[2], deadline}
        end
    end

    if projection == 'state' or projection == 'handoff' or projection == 'handoff_destination' then
        local scope, row = scopes[1], result[1]
        local s, i, h, r = 's' .. scope, inbox_field_tag .. scope, 'h' .. scope, 'r' .. scope
        local size, count
        if row[1] then
            size, count = queue_shape(scope, true)
            if not payload_lengths(s, i, h, size) then return bad_row() end
            row[3] = redis.call('HGET', hash, projection == 'state' and s or h)
        else
            if redis.call('HEXISTS', hash, s) ~= 0 or redis.call('HEXISTS', hash, i) ~= 0
                or redis.call('HEXISTS', hash, h) ~= 0 or redis.call('HEXISTS', hash, r) ~= 0
                or not queue_shape(scope, false) then
                return bad_row()
            end
            row[3] = false
        end
        if projection ~= 'state' then
            local deadline = false
            if row[1] then
                local length = redis.call('HSTRLEN', hash, r)
                if length ~= 0 and length ~= 8 then return bad_row() end
                deadline = ready_deadline(scope, redis.call('HGET', hash, r), true)
                if deadline == nil then return bad_row() end
            end
            row[4] = deadline
        end
        if projection == 'handoff_destination' then
            row[5], row[6] = false, false
            local revision_start = tonumber(ARGV[9])
            local job_limit, job_count_start = tonumber(ARGV[11]), tonumber(ARGV[15])
            if row[1] and bit.band(string.byte(row[2], tonumber(ARGV[7])), tonumber(ARGV[8])) == 0
                and string.sub(row[2], revision_start, revision_start + 7) == ARGV[10]
                and expiry_elapsed(row[2], tonumber(ARGV[12]), ARGV[14])
                and expiry_elapsed(row[2], tonumber(ARGV[13]), ARGV[14])
                and (job_limit == -1 or (job_limit >= 0
                    and string.byte(row[2], job_count_start) <= job_limit
                    and string.sub(row[2], job_count_start + 1, job_count_start + 7) == '\0\0\0\0\0\0\0')) then
                row[5] = redis.call('HGET', hash, s)
                if job_limit >= 0 then
                    row[6] = inbox_payload(scope, redis.call('HGET', hash, i), {size, count})
                    if not row[6] then return bad_row() end
                end
            end
        end
        return result
    end

    -- Check every row's shape before fetching any payloads. For batch reads,
    -- charge repeated output slots even though Redis sends each distinct row once.
    local full = projection == 'point' or projection == 'batch'
    local retired = projection == 'retired'
    -- Retired is a point read. A cheap projection check can omit the
    -- inbox; the client still authenticates the control and the handoff.
    local include_retired_inbox = retired and result[1][1]
        and bit.band(string.byte(result[1][2], tonumber(ARGV[7])), tonumber(ARGV[8])) == tonumber(ARGV[9])
    local head_only = projection == 'inbox_head'
    local skip_inbox = false
    local control = result[1][2]
    if control and head_only then
        local claim_flags = tonumber(ARGV[10])
        local limit = tonumber(ARGV[19])
        skip_inbox = not (bit.band(string.byte(control, tonumber(ARGV[7])), tonumber(ARGV[8])) == 0
            and bit.band(string.byte(control, tonumber(ARGV[9])), claim_flags) == claim_flags
            and expiry_elapsed(control, tonumber(ARGV[11]), ARGV[13])
            and expiry_elapsed(control, tonumber(ARGV[12]), ARGV[13])
            and (limit == -1 or struct.unpack('<I4', control, tonumber(ARGV[18])) < limit))
    elseif control and complete then
        local position, owner = tonumber(ARGV[7]), tonumber(ARGV[9])
        skip_inbox = bit.band(string.byte(control, tonumber(ARGV[13])), tonumber(ARGV[14])) == 0
            or string.sub(control, position, position + 15) ~= ARGV[8]
            or string.sub(control, owner, owner + 15) ~= ARGV[10]
            or expiry_elapsed(control, tonumber(ARGV[11]), ARGV[12])
    end
    local state_only = projection == 'states'
    local width = full and 4 or (include_retired_inbox and 3 or (skip_inbox and 1 or 2))
    local inbox_shapes = not state_only and not skip_inbox and (not retired or include_retired_inbox) and {}
    local bytes = 0
    for n, scope in ipairs(scopes) do
        local s, i, h, r = 's' .. scope, inbox_field_tag .. scope, 'h' .. scope, 'r' .. scope
        local present = result[n][1]
        if copies then bytes = bytes + copies[n] * (12 * 16 + control_len + 20 + 8) end
        if present and not skip_inbox then
            local size, count, summary = queue_shape(scope, true)
            local state, inbox, handoff = payload_lengths(s, i, h, size)
            if not state then return bad_row() end
            if inbox_shapes then
                inbox_shapes[n] = {size, count, (observe or complete or head_only) and summary or nil}
            end
            if copies then
                local payload = state_only and state
                    or (inbox + (full and (state + handoff) or 0))
                bytes = bytes + copies[n] * payload
            end
        elseif not present and (redis.call('HEXISTS', hash, s) ~= 0 or redis.call('HEXISTS', hash, i) ~= 0
            or redis.call('HEXISTS', hash, h) ~= 0 or not queue_shape(scope, false)) then
            return bad_row()
        end
        local length = redis.call('HSTRLEN', hash, r)
        if length ~= 0 and (not present or length ~= 8) then return bad_row() end
        local tail = n * width
        fields[tail] = r
        if full then
            fields[tail-3], fields[tail-2], fields[tail-1] = s, i, h
        elseif include_retired_inbox then
            fields[tail-2], fields[tail-1] = i, h
        elseif retired then
            fields[tail-1] = h
        elseif not skip_inbox then
            fields[tail-1] = state_only and s or i
        end
    end
    local oversized = reply_limit and bytes > reply_limit
    if oversized then
        -- The client can still validate bounded controls and the readiness
        -- index. Compact just the deadline fields; do not fetch any bodies.
        for n = 1, #scopes do fields[n] = fields[n * width] end
        width = 1
    end
    local parts = redis.call('HMGET', hash, unpack(fields, 1, #scopes * width))
    for n, row in ipairs(result) do
        local tail = n * width
        local deadline = ready_deadline(scopes[n], parts[tail], row[1])
        if deadline == nil then return bad_row() end
        local inbox = false
        if not oversized and inbox_shapes and row[1] then
            local offset = (full or retired) and 2 or 1
            local metadata, shape = parts[tail - offset], inbox_shapes[n]
            if complete then
                inbox = completion_payload(scopes[n], metadata, shape)
            elseif head_only then
                inbox = head_payload(scopes[n], metadata, shape)
            else
                inbox = inbox_payload(scopes[n], metadata, shape, observe)
            end
            if not inbox then return bad_row() end
        end
        if oversized then
            row[3] = deadline
        elseif full then
            row[3], row[4], row[5], row[6] = parts[tail-3], inbox, parts[tail-1], deadline
        elseif retired then
            row[3] = inbox
            row[4], row[5] = parts[tail-1], deadline
        else
            row[3], row[4] = state_only and parts[tail-1] or inbox, deadline
        end
    end
    if copies then return {oversized and 0 or 1, result} end
    return result
end

if mode == 'batch' or mode == 'inboxes' or mode == 'states' then
    local scopes, copies = {}, {}
    for n = 7, #ARGV, 2 do
        scopes[#scopes+1], copies[#copies+1] = ARGV[n], tonumber(ARGV[n+1])
    end
    return rows(scopes, mode, copies, tonumber(ARGV[6]))
end
if mode == 'point' or mode == 'control' or mode == 'state' or mode == 'handoff'
    or mode == 'inbox' or mode == 'inbox_head' or mode == 'inbox_completion'
    or mode == 'retired' or mode == 'handoff_destination' then
    local result = rows({ARGV[6]}, mode, nil, nil, nil, mode == 'point' and ARGV[7])
    return result.err and result or result[1]
end
if mode == 'observe' then
    local result = rows({ARGV[6]}, mode)
    if type(result) == 'number' or result.err then return result end
    return #result == 3 and result or result[1]
end
if mode == 'inbox_head_tail' then return queue_tail(false) end
if mode == 'inbox_completion_tail' then return queue_tail(true) end
if mode == 'open' then
    if not redis.acl_check_cmd then
        return redis.error_reply('UIGRAM_UNSUPPORTED Redis 7.0 or compatible server required')
    end
    -- Check commands an empty namespace would not otherwise exercise.
    -- The current EVAL_RO and the reads below check the remaining read ACLs.
    local queue, order = queue_key(''), queue_order_key('')
    local required = {
        {'EVALSHA_RO', ARGV[6], #KEYS, unpack(KEYS)},
        {'EVALSHA', ARGV[7], #KEYS, unpack(KEYS)},
        {'EVAL', ARGV[8], #KEYS, unpack(KEYS)},
        {'PING'},
        {'UNWATCH'},
        {'HMGET', hash, ''},
        {'HEXISTS', hash, ''},
        {'ZMSCORE', index, ''},
        {'ZSCORE', index, ''},
        {'ZSCORE', ready, ''},
        {'HSET', hash, '', '0'},
        {'HDEL', hash, ''},
        {'PTTL', queue},
        {'HLEN', queue},
        {'HSTRLEN', queue, ''},
        {'HEXISTS', queue, ''},
        {'HGET', queue, ''},
        {'HMGET', queue, ''},
        {'HSET', queue, '', '0'},
        {'HDEL', queue, ''},
        {'PTTL', order},
        {'ZCARD', order},
        {'ZCOUNT', order, 0, 0},
        {'ZRANGE', order, 0, 0},
        {'ZSCORE', order, ''},
        {'ZADD', order, 0, ''},
        {'ZREM', order, ''},
        {'ZADD', index, 0, ''},
        {'ZADD', ready, 0, ''},
        {'ZREM', ready, ''},
        {'TIME'},
    }
    for _, command in ipairs(required) do
        if not redis.acl_check_cmd(unpack(command)) then
            return redis.error_reply('NOPERM Uigram storage and pool permissions are required')
        end
    end
end

-- Check namespace shape on open and before lexicographic scans. Point
-- reads check only the requested row rather than probing unrelated keys.
local count, ready_count = namespace_counts()
if not count or redis.call('ZCOUNT', index, 0, 0) ~= count
    or redis.call('ZCOUNT', ready, 0, 0) ~= ready_count then
    return redis.error_reply('UIGRAM_CORRUPT inconsistent namespace counts or scores')
end

local tags = {'v', 'c', 's', inbox_field_tag, 'q', 'h'}
local function has_parts(scope)
    for _, tag in ipairs(tags) do
        if redis.call('HEXISTS', hash, tag .. scope) == 0 then return false end
    end
    return true
end

local function ready_scope(member)
    if #member <= 8 or #member > scope_limit + 8 then return nil end
    return string.sub(member, 9)
end
if mode == 'open' then
    local member = redis.call('ZRANGE', ready, 0, 0)[1]
    local ready_sample = member and ready_scope(member) or false
    if member and not ready_sample then return bad_row() end
    local scope = redis.call('ZRANGE', index, 0, 0)[1]
    if not scope then return {} end
    local scopes = {scope}
    local members = {}
    if ready_sample then
        if ready_sample == scope then
            members[1] = member
        else
            scopes[2], members[2] = ready_sample, member
        end
    end
    local result = rows(scopes, 'probe', nil, nil, members)
    if result.err then return result end
    for n, row in ipairs(result) do result[n] = {scopes[n], row} end
    return result
end

if mode == 'ready' then
    local successor, limit, deadline, key = ARGV[6], tonumber(ARGV[7]), ARGV[8], ARGV[9]
    local lower = '-'
    if deadline then
        lower = key and '(' .. deadline .. key or '[' .. deadline
    end
    local page
    if successor == '' then
        page = redis.call('ZRANGE', ready, lower, '+', 'BYLEX', 'LIMIT', 0, 1)
    elseif successor == '+' then
        page = redis.call('ZRANGE', ready, lower, '+', 'BYLEX', 'LIMIT', 0, limit)
    else
        page = redis.call('ZRANGE', ready, lower, '(' .. successor, 'BYLEX', 'LIMIT', 0, limit)
        if #page < limit then
            -- Cover the split itself: a bare deadline has no scope key and
            -- must be reported as corruption, not skipped by both ranges.
            local future = redis.call('ZRANGE', ready, '[' .. successor, '+', 'BYLEX', 'LIMIT', 0, 1)
            if future[1] then page[#page + 1] = future[1] end
        end
    end
    if #page == 0 then return page end
    local scopes = {}
    for n, member in ipairs(page) do
        local scope = ready_scope(member)
        if not scope then return bad_row() end
        scopes[n] = scope
    end
    local result = rows(scopes, 'probe', nil, nil, page)
    if result.err then return result end
    for n, row in ipairs(result) do row[1], row[2], row[3] = page[n], row[1], row[2] end
    return result
end

local page = redis.call('ZRANGE', index, ARGV[6], '+', 'BYLEX', 'LIMIT', 0, ARGV[7])
for _, scope in ipairs(page) do
    if #scope == 0 or #scope > scope_limit or not has_parts(scope)
        or not queue_shape(scope, true) then return bad_row() end
    local r = 'r' .. scope
    local length = redis.call('HSTRLEN', hash, r)
    if (length ~= 0 and length ~= 8)
        or ready_deadline(scope, redis.call('HGET', hash, r), true) == nil then
        return bad_row()
    end
end
return page

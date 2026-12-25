package cachelayer

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Keys in Redis, all behind the prefix:
//
//	v:<key>  the value: a hash with the data and the versions of its tags
//	l:<key>  a lease: somebody is loading this key
//	t:<tag>  the version of a tag, a random string
//	epoch    the version of the whole cache, a tag that every value has
//
// Invalidating never searches for values. Deleting a version makes all values
// and leases that carry it worthless, and the next reader makes a new one. That
// also covers versions which Redis itself evicts for lack of memory.

// leaseTime is how long a loader may take if its result is to be stored.
const leaseTime = 5 * time.Minute

// lease is the right to store a value, given out on a miss. It is void as soon
// as the key, one of the tags or the whole cache is invalidated.
type lease struct {
	token, epoch string
	versions     []string // of the tags of the policy, in their order
}

// luaVersion returns the version stored under a name, which it creates if
// needed, and makes sure that it lives for at least ms (0: for ever).
const luaVersion = `
local function version(name, new, ms)
	local v = redis.call('GET', name)
	if not v then
		if ms > 0 then redis.call('SET', name, new, 'PX', ms) else redis.call('SET', name, new) end
		return new
	end
	local left = redis.call('PTTL', name)
	if left >= 0 then
		if ms == 0 then redis.call('PERSIST', name)
		elseif left < ms then redis.call('PEXPIRE', name, ms) end
	end
	return v
end
local function now()
	local t = redis.call('TIME')
	return t[1] * 1000 + math.floor(t[2] / 1000)
end
`

// KEYS: value, lease, epoch. ARGV: prefix of tags, new token, lease time (0: no
// lease wanted), tags...
var getScript = redis.NewScript(luaVersion + `
local raw = redis.call('HGETALL', KEYS[1])
if #raw > 0 then
	local value, tags, valid = {}, {}, true
	for i = 1, #raw, 2 do
		if raw[i]:sub(1, 1) == '#' then
			local tag = raw[i]:sub(2)
			tags[#tags + 1] = tag
			valid = valid and redis.call('GET', ARGV[1] .. tag) == raw[i + 1]
		else
			value[raw[i]] = raw[i + 1]
		end
	end
	valid = valid and redis.call('GET', KEYS[3]) == value.epoch
	if valid and value.idle then
		local ms = tonumber(value.idle)
		if value.limit then ms = math.min(ms, tonumber(value.limit) - now()) end
		valid = ms > 0
		if valid then redis.call('PEXPIRE', KEYS[1], ms) end
	end
	if valid then
		return {1, value.data or '', value.missing or '', value.idle or '', redis.call('PTTL', KEYS[1]), unpack(tags)}
	end
	redis.call('DEL', KEYS[1])
end
local ms = tonumber(ARGV[3])
if ms == 0 then return {0} end
local reply = {0, version(KEYS[2], ARGV[2], ms), version(KEYS[3], ARGV[2], 0)}
for i = 4, #ARGV do reply[i] = version(ARGV[1] .. ARGV[i], ARGV[2], ms) end
return reply
`)

// KEYS: value, lease, epoch. ARGV: prefix of tags, lease token (empty: Set,
// which needs no permission), epoch or new token, channel, message, data,
// missing, ttl, idle, limit, then tag and version in turn.
var storeScript = redis.NewScript(luaVersion + `
local forced = ARGV[2] == ''
local ttl, idle, limit = tonumber(ARGV[8]), tonumber(ARGV[9]), tonumber(ARGV[10])
if not forced then
	if redis.call('GET', KEYS[2]) ~= ARGV[2] or redis.call('GET', KEYS[3]) ~= ARGV[3] then return 0 end
	for i = 11, #ARGV, 2 do
		if redis.call('GET', ARGV[1] .. ARGV[i]) ~= ARGV[i + 1] then return 0 end
	end
end
redis.call('DEL', KEYS[1], KEYS[2])
redis.call('HSET', KEYS[1], 'data', ARGV[6], 'epoch', version(KEYS[3], ARGV[3], 0))
if ARGV[7] ~= '' then redis.call('HSET', KEYS[1], 'missing', ARGV[7]) end
local life = ttl
if idle > 0 then
	life = limit
	redis.call('HSET', KEYS[1], 'idle', ARGV[9])
	if limit > 0 then redis.call('HSET', KEYS[1], 'limit', string.format('%.0f', now() + limit)) end
	redis.call('PEXPIRE', KEYS[1], idle)
elseif ttl > 0 then
	redis.call('PEXPIRE', KEYS[1], ttl)
end
for i = 11, #ARGV, 2 do
	redis.call('HSET', KEYS[1], '#' .. ARGV[i], version(ARGV[1] .. ARGV[i], ARGV[i + 1], life))
end
if forced then redis.call('PUBLISH', ARGV[4], ARGV[5]) end
return 1
`)

// redisTier is the L2 tier.
type redisTier struct {
	client *redis.Client
	prefix string
	stop   context.CancelFunc // ends the listener; nil without one
}

func newRedisTier(client *redis.Client, prefix string) *redisTier {
	return &redisTier{client: client, prefix: prefix + ":"}
}

func (r *redisTier) keys(key string) []string {
	return []string{r.prefix + "v:" + key, r.prefix + "l:" + key, r.prefix + "epoch"}
}

func (r *redisTier) channel() string { return r.prefix + "invalidate" }

// found is the answer of Redis: a value, or a lease to store one.
type found struct {
	hit, missing, sliding bool
	data                  []byte
	tags                  []string
	ttl                   time.Duration // what is left of it, 0 for no end
	lease                 *lease
}

func (r *redisTier) get(ctx context.Context, key string, tags []string, wantLease bool) (found, error) {
	var ms int64
	if wantLease {
		ms = leaseTime.Milliseconds()
	}
	args := []any{r.prefix + "t:", rand.Text(), ms}
	for _, tag := range tags {
		args = append(args, tag)
	}
	reply, err := getScript.Run(ctx, r.client, r.keys(key), args...).Slice()
	if err != nil {
		return found{}, fmt.Errorf("cachelayer: redis get %q: %w", key, err)
	}
	if reply[0] == int64(0) {
		if !wantLease {
			return found{}, nil
		}
		s := texts(reply[1:])
		return found{lease: &lease{token: s[0], epoch: s[1], versions: s[2:]}}, nil
	}
	s := texts(reply[1:4])
	f := found{hit: true, data: []byte(s[0]), missing: s[1] != "", sliding: s[2] != "", tags: texts(reply[5:])}
	if left := reply[4].(int64); left >= 0 {
		f.ttl = max(time.Duration(left)*time.Millisecond, 1) // 0 would mean no end
	}
	return f, nil
}

func texts(values []any) []string {
	s := make([]string, len(values))
	for i, v := range values {
		s[i], _ = v.(string)
	}
	return s
}

// store writes a loaded value if the lease is still good, and tells whether it
// was.
func (r *redisTier) store(ctx context.Context, e entry, p policy, l *lease) (bool, error) {
	return r.write(ctx, e, p, l.token, l.epoch, l.versions)
}

// set writes a value unconditionally, voids all leases and tells the others.
func (r *redisTier) set(ctx context.Context, e entry, p policy) error {
	fresh := rand.Text() // for versions that do not exist yet
	versions := make([]string, len(p.tags))
	for i := range versions {
		versions[i] = fresh
	}
	_, err := r.write(ctx, e, p, "", fresh, versions)
	return err
}

func (r *redisTier) write(ctx context.Context, e entry, p policy, token, epoch string, versions []string) (bool, error) {
	missing := ""
	if e.missing {
		missing = "1"
	}
	args := []any{r.prefix + "t:", token, epoch, r.channel(), msgKey + e.key, e.data, missing,
		millis(p.ttl), millis(p.idle), millis(p.limit)}
	for i, tag := range p.tags {
		args = append(args, tag, versions[i])
	}
	stored, err := storeScript.Run(ctx, r.client, r.keys(e.key), args...).Bool()
	if err != nil {
		return false, fmt.Errorf("cachelayer: redis set %q: %w", e.key, err)
	}
	return stored, nil
}

// millis rounds up, because 0 means no expiry.
func millis(d time.Duration) string {
	ms := d.Milliseconds()
	if d%time.Millisecond > 0 {
		ms++
	}
	return strconv.FormatInt(ms, 10)
}

// Messages on the channel: one of these, followed by the name of what is gone.
const (
	msgKey = "k"
	msgTag = "t"
	msgAll = "*"
)

func (r *redisTier) delete(ctx context.Context, key string) error {
	return r.drop(ctx, msgKey+key, r.keys(key)[:2]...)
}

func (r *redisTier) deleteTag(ctx context.Context, tag string) error {
	return r.drop(ctx, msgTag+tag, r.prefix+"t:"+tag)
}

// drop deletes keys and tells the other processes, both or neither.
func (r *redisTier) drop(ctx context.Context, message string, keys ...string) error {
	_, err := r.client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, keys...)
		p.Publish(ctx, r.channel(), message)
		return nil
	})
	if err != nil {
		return fmt.Errorf("cachelayer: redis delete: %w", err)
	}
	return nil
}

// flush makes everything invalid at once by dropping the epoch. The search
// after that only gives back memory; what it hits by accident of newer values
// is loaded again.
func (r *redisTier) flush(ctx context.Context) error {
	if err := r.drop(ctx, msgAll, r.prefix+"epoch"); err != nil {
		return err
	}
	literal := strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`).Replace(r.prefix)
	scan := r.client.Scan(ctx, 0, literal+"[vlt]:*", 500).Iterator()
	pipe := r.client.Pipeline()
	for key := range scan.Vals(ctx) {
		pipe.Unlink(ctx, key)
		if pipe.Len() == 500 {
			if _, err := pipe.Exec(ctx); err != nil {
				return fmt.Errorf("cachelayer: redis flush: %w", err)
			}
		}
	}
	_, err := pipe.Exec(ctx) // does nothing when empty
	if err := errors.Join(scan.Err(), err); err != nil {
		return fmt.Errorf("cachelayer: redis flush: %w", err)
	}
	return nil
}

// listen applies the invalidations of all processes to the memory tier until
// close is called. When the connection has been silent for the time quiet it is
// tested, and after the same time again it is given up.
func (r *redisTier) listen(m *memory, quiet time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	r.stop = cancel
	go func() {
		for ctx.Err() == nil {
			r.hear(ctx, m, quiet)
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	}()
}

// hear listens on one connection until it breaks.
func (r *redisTier) hear(ctx context.Context, m *memory, quiet time.Duration) {
	ps := r.client.Subscribe(ctx, r.channel())
	defer ps.Close()
	defer context.AfterFunc(ctx, func() { ps.Close() })() // ends a blocking receive
	silent := false
	for {
		message, err := ps.ReceiveTimeout(ctx, quiet)
		if err != nil {
			var timeout interface{ Timeout() bool }
			if silent || !errors.As(err, &timeout) || !timeout.Timeout() || ps.Ping(ctx) != nil {
				return
			}
			silent = true
			continue
		}
		silent = false
		switch message := message.(type) {
		case *redis.Subscription:
			// Whatever was said before this moment has been missed.
			m.clear()
		case *redis.Message:
			if message.Payload == "" {
				continue
			}
			switch kind, name := message.Payload[:1], message.Payload[1:]; kind {
			case msgKey:
				m.invalidate(name)
			case msgTag:
				m.invalidateTag(name)
			default:
				m.clear()
			}
		}
	}
}

// close does not wait for the listener, which may be stuck in connecting to a
// server that does not answer.
func (r *redisTier) close() {
	if r.stop != nil {
		r.stop()
	}
}

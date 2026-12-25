package cachelayer

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// entry is a value in the memory tier, in encoded form.
type entry struct {
	key      string
	data     []byte
	missing  bool // the source does not have the key
	tags     []string
	expires  time.Time     // zero: never
	deadline time.Time     // for sliding expiry: limit of expires, zero: none
	idle     time.Duration // for sliding expiry: how far a read moves expires
}

// touch sets the time of expiry as of a read, or a write, at now.
func (e *entry) touch(now time.Time) {
	e.expires = e.deadline
	if e.idle > 0 {
		if t := now.Add(e.idle); e.deadline.IsZero() || t.Before(e.deadline) {
			e.expires = t
		}
	}
}

// memory is the L1 tier: an LRU list with an index by tag. It also keeps the
// flights, the fetches going on for keys that it does not have.
//
// They share a mutex because their relation is what prevents stale values:
// invalidating a key and disowning its flight is one step, and so is checking
// whether a flight is disowned and storing its result.
type memory struct {
	mu       sync.Mutex
	capacity int
	recent   *list.List // of *entry, most recently used first
	items    map[string]*list.Element
	byTag    map[string]map[string]struct{}
	flights  map[string]*flight

	evictions atomic.Int64
}

// flight is one fetch that any number of callers wait for.
type flight struct {
	key     string
	ctx     context.Context
	cancel  context.CancelFunc
	waiting int // guarded by memory.mu

	done  chan struct{} // closed when entry and err are set
	entry entry
	err   error
}

func newMemory(capacity int) *memory {
	m := &memory{capacity: capacity}
	m.reset()
	return m
}

func (m *memory) reset() {
	m.recent = list.New()
	m.items = map[string]*list.Element{}
	m.byTag = map[string]map[string]struct{}{}
	m.flights = map[string]*flight{}
}

func (m *memory) enabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.capacity > 0
}

func (m *memory) size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.items)
}

// getOrJoin returns the entry for a key, or else the flight that is fetching
// it. If there was none, it returns a new one, and first is true: the caller
// has to carry it out.
func (m *memory) getOrJoin(ctx context.Context, key string) (e entry, f *flight, first bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if el, ok := m.items[key]; ok {
		e := el.Value.(*entry)
		now := time.Now()
		if e.expires.IsZero() || now.Before(e.expires) {
			e.touch(now)
			m.recent.MoveToFront(el)
			return *e, nil, false
		}
		m.remove(el)
	}
	f, ok := m.flights[key]
	if !ok {
		f = &flight{key: key, done: make(chan struct{})}
		// One caller giving up must not fail the others.
		f.ctx, f.cancel = context.WithCancel(context.WithoutCancel(ctx))
		m.flights[key] = f
	}
	f.waiting++
	return entry{}, f, !ok
}

// leave is called by those who do not want to wait any longer. The last one
// ends the flight.
func (m *memory) leave(f *flight) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f.waiting--
	if f.waiting == 0 {
		f.cancel()
		m.disown(f.key, f)
	}
}

// land ends a flight and stores its result, unless the flight was disowned.
func (m *memory) land(f *flight, e entry, err error, keep bool) {
	m.mu.Lock()
	if m.flights[f.key] == f {
		delete(m.flights, f.key)
		if err == nil && keep {
			m.put(e)
		}
	}
	m.mu.Unlock()
	f.entry, f.err = e, err
	f.cancel()
	close(f.done)
}

// disown separates a flight from its key. Those who wait still get its result,
// but it is not stored, and later callers start a new flight.
func (m *memory) disown(key string, f *flight) {
	if m.flights[key] == f {
		delete(m.flights, key)
	}
}

// set stores an entry that is newer than the result of any flight.
func (m *memory) set(e entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.flights, e.key)
	m.put(e)
}

func (m *memory) invalidate(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.flights, key)
	if el, ok := m.items[key]; ok {
		m.remove(el)
	}
}

func (m *memory) invalidateTag(tag string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Which tags the result of a flight will have is not known yet, so all of
	// them are suspects. The price is another fetch.
	clear(m.flights)
	for key := range m.byTag[tag] {
		m.remove(m.items[key])
	}
}

func (m *memory) clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reset()
}

// disable clears the tier and stores nothing from now on.
func (m *memory) disable() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.capacity = 0
	m.reset()
}

// put and remove expect the lock to be held.
func (m *memory) put(e entry) {
	if m.capacity == 0 {
		return
	}
	if el, ok := m.items[e.key]; ok {
		m.remove(el)
	}
	for len(m.items) >= m.capacity {
		m.remove(m.recent.Back())
		m.evictions.Add(1)
	}
	m.items[e.key] = m.recent.PushFront(&e)
	for _, tag := range e.tags {
		if m.byTag[tag] == nil {
			m.byTag[tag] = map[string]struct{}{}
		}
		m.byTag[tag][e.key] = struct{}{}
	}
}

func (m *memory) remove(el *list.Element) {
	e := m.recent.Remove(el).(*entry)
	delete(m.items, e.key)
	for _, tag := range e.tags {
		delete(m.byTag[tag], e.key)
		if len(m.byTag[tag]) == 0 {
			delete(m.byTag, tag)
		}
	}
}

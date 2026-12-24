package main

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// findings collects broken promises. The run goes on after one, up to a limit.
type findings struct {
	mu     sync.Mutex
	texts  []string
	counts map[string]int
}

func (f *findings) add(kind, format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.counts == nil {
		f.counts = map[string]int{}
	}
	f.counts[kind]++
	if f.counts[kind] <= 5 {
		text := kind + ": " + fmt.Sprintf(format, args...)
		f.texts = append(f.texts, text)
		fmt.Printf("%s FAIL %s\n", time.Now().Format("15:04:05.000"), text)
	}
}

func (f *findings) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.counts {
		n += c
	}
	return n
}

// payload is what the message `id` must hold: its size and bytes follow from the id and the seed.
func payload(seed uint64, id string) []byte {
	r, size := shape(seed, id)
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func shape(seed uint64, id string) (*rand.Rand, int) {
	h := fnv.New64a()
	h.Write([]byte(id))
	r := rand.New(rand.NewPCG(seed, h.Sum64()))
	size := r.IntN(300)
	switch k := r.IntN(1000); {
	case k == 0:
		size = r.IntN(900_000)
	case k < 10:
		size = r.IntN(200_000)
	case k < 100:
		size = r.IntN(10_000)
	}
	return r, size
}

// book holds what the server has told about one stream, to any client, in all its lives.
type book struct {
	stream string
	seed   uint64
	bad    *findings

	mu      sync.Mutex
	seqOf   map[string]uint64 // of every message acknowledged to its publisher
	idOf    map[uint64]string // of every sequence acknowledged or delivered
	subject map[string]string
	last    uint64 // highest sequence acknowledged
	size    int    // bytes acknowledged

	deleted  map[uint64]bool
	purged   map[string]uint64 // of each subject, or of all with "", what is below
	removals int
}

func newBook(stream string, seed uint64, bad *findings) *book {
	return &book{stream: stream, seed: seed, bad: bad, seqOf: map[string]uint64{}, idOf: map[uint64]string{}, subject: map[string]string{},
		deleted: map[uint64]bool{}, purged: map[string]uint64{}}
}

// place notes that `seq` holds `id`. A sequence never changes hands.
func (b *book) place(id string, seq uint64, by string) {
	if old, ok := b.idOf[seq]; ok && old != id {
		b.bad.add("sequence reused", "%s: %d was %s, now %s (%s)", b.stream, seq, old, id, by)
	}
	b.idOf[seq] = id
}

func (b *book) acknowledged(id, subject string, seq uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.place(id, seq, "PubAck")
	if _, ok := b.seqOf[id]; !ok {
		_, size := shape(b.seed, id)
		b.size += size
	}
	b.seqOf[id] = seq
	b.subject[id] = subject
	b.last = max(b.last, seq)
}

// delivered checks a message that the server handed out.
func (b *book) delivered(id, subject string, seq uint64, data []byte, by string) {
	if !bytes.Equal(data, payload(b.seed, id)) {
		b.bad.add("wrong bytes", "%s: %d (%s) with %d bytes (%s)", b.stream, seq, id, len(data), by)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.place(id, seq, by)
	if want, ok := b.subject[id]; ok && want != subject {
		b.bad.add("wrong subject", "%s: %d (%s) on %s instead of %s", b.stream, seq, id, subject, want)
	}
	if want, ok := b.seqOf[id]; ok && want != seq {
		b.bad.add("stored twice", "%s: %s is at %d and at %d (%s)", b.stream, id, want, seq, by)
	}
}

func (b *book) lastAcknowledged() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.last
}

func (b *book) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.seqOf)
}

// gone tells whether a client had the message removed. The caller holds the lock.
func (b *book) gone(subject string, seq uint64) bool {
	return b.deleted[seq] || seq < b.purged[""] || seq < b.purged[subject]
}

// victim gives an acknowledged message near the end that nobody has removed yet, or 0.
func (b *book) victim(r *rand.Rand) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	for range 20 {
		seq := b.last - min(b.last, uint64(r.IntN(5000)))
		id := b.idOf[seq]
		if at, ok := b.seqOf[id]; ok && at == seq && !b.gone(b.subject[id], seq) {
			return seq
		}
	}
	return 0
}

func (b *book) remove(seq uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deleted[seq] = true
	b.removals++
}

func (b *book) purge(subject string, below uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.purged[subject] = max(b.purged[subject], below)
	b.removals++
}

// expected gives the sequences that must be in the stream once all its publishers are answered: all
// that nobody removed, or the newest `total`, or the newest `perSubject` of each subject.
func (b *book) expected(total, perSubject int) map[uint64]string {
	b.mu.Lock()
	defer b.mu.Unlock()
	groups := map[string][]uint64{}
	for id, seq := range b.seqOf {
		if b.gone(b.subject[id], seq) {
			continue
		}
		key := ""
		if perSubject > 0 {
			key = b.subject[id]
		}
		groups[key] = append(groups[key], seq)
	}
	keep := total + perSubject
	want := map[uint64]string{}
	for _, seqs := range groups {
		slices.Sort(seqs)
		if keep > 0 && len(seqs) > keep {
			seqs = seqs[len(seqs)-keep:]
		}
		for _, seq := range seqs {
			want[seq] = b.idOf[seq]
		}
	}
	return want
}

// receipts holds what one consumer got and confirmed.
type receipts struct {
	*book
	name string

	mu        sync.Mutex
	got       map[uint64]int
	confirmed map[uint64]time.Time
}

func newReceipts(b *book, name string) *receipts {
	return &receipts{book: b, name: name, got: map[uint64]int{}, confirmed: map[uint64]time.Time{}}
}

// received notes a delivery that answers a request made at `asked`. Only a request made after the
// confirmation proves that the server has forgotten it.
func (r *receipts) received(id, subject string, seq uint64, data []byte, asked time.Time) {
	r.delivered(id, subject, seq, data, "consumer "+r.name)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got[seq]++
	if at, ok := r.confirmed[seq]; ok && at.Before(asked) {
		r.bad.add("delivered after its confirmation", "%s > %s: %d (%s), confirmed %v before the request", r.stream, r.name, seq, id, asked.Sub(at))
	}
}

func (r *receipts) confirm(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.confirmed[seq]; !ok {
		r.confirmed[seq] = time.Now()
	}
}

func (r *receipts) numbers() (deliveries, again, confirmed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.got {
		deliveries += n
		again += n - 1
	}
	return deliveries, again, len(r.confirmed)
}

// complete checks that everything acknowledged to a publisher has reached the consumer.
func (r *receipts) complete() {
	r.book.mu.Lock()
	defer r.book.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, seq := range r.seqOf {
		if r.got[seq] == 0 {
			r.bad.add("never delivered", "%s > %s: %d (%s)", r.stream, r.name, seq, id)
		}
	}
}

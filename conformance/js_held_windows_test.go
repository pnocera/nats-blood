package conformance

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// TestJSHeldFile purges a stream while another program, such as a virus scanner, holds its files open
// and does not let them be deleted. What is published and confirmed afterwards must outlive a kill.
// The Go server is not asked: after such a purge it stores nothing any more.
func TestJSHeldFile(t *testing.T) {
	t.Parallel()
	if *bloodPath == "" {
		t.Skip("no Blood server")
	}
	for _, which := range []string{"the only file", "all files", "the second file"} {
		size := 200_000 // for several files
		if which == "the only file" {
			size = 1000
		}
		for _, when := range []string{"published after the release", "published while held"} {
			t.Run(which+"/"+when, func(t *testing.T) {
				t.Parallel()
				dir := filepath.ToSlash(t.TempDir())
				s := start(t, *bloodPath, "-js", "-sd", dir)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				open := func() (jetstream.JetStream, func()) {
					nc := dial(t, s)
					js, err := jetstream.New(nc)
					must(t, err)
					return js, nc.Close
				}
				js, done := open()
				st, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s"}})
				must(t, err)
				mark := "held-file-test "
				confirmed := map[uint64]string{}
				publish := func(from, n int) {
					for i := from; i < from+n; i++ {
						body := fmt.Sprint(mark, i, string(bytes.Repeat([]byte("x"), size)))
						a, err := js.Publish(ctx, "s", []byte(body))
						must(t, err)
						confirmed[a.Sequence] = body
					}
				}
				publish(0, 300)
				var held []syscall.Handle
				release := func() {
					for _, h := range held {
						syscall.CloseHandle(h)
					}
					held = nil
				}
				defer release()
				files := 0
				must(t, filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
					if err != nil || d.IsDir() {
						return err
					}
					if b, err := os.ReadFile(p); err != nil || !bytes.Contains(b, []byte(mark)) {
						return nil
					}
					if files++; which == "the second file" && files != 2 {
						return nil
					}
					name, err := syscall.UTF16PtrFromString(p)
					if err != nil {
						return err
					}
					h, err := syscall.CreateFile(name, syscall.GENERIC_READ, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE, nil, syscall.OPEN_EXISTING, 0, 0)
					if err != nil {
						return err
					}
					held = append(held, h)
					return nil
				}))
				if len(held) == 0 {
					t.Skip("no file with the messages could be opened")
				}
				t.Logf("%d of %d files held", len(held), files)
				if err := st.Purge(ctx); err != nil { // then the old messages stay
					t.Logf("purge: %v", err)
				} else {
					clear(confirmed)
				}
				if when == "published while held" {
					publish(300, 200)
					release()
				} else {
					release()
					publish(300, 200)
				}
				done()
				s.Kill()
				must(t, s.Restart())
				js, done = open()
				defer done()
				st, err = js.Stream(ctx, "S")
				if err != nil {
					t.Fatalf("the stream is gone: %v\n%s", err, s.Log())
				}
				lost := 0
				for seq, body := range confirmed {
					if m, err := st.GetMsg(ctx, seq); err != nil || string(m.Data) != body {
						if lost++; lost == 1 {
							t.Errorf("message %d: %v", seq, err)
						}
					}
				}
				i := st.CachedInfo().State
				t.Logf("after the kill: %d messages, %d to %d", i.Msgs, i.FirstSeq, i.LastSeq)
				if lost > 0 || i.Msgs != uint64(len(confirmed)) {
					t.Errorf("%d of %d confirmed messages lost, the stream says %d\n%s", lost, len(confirmed), i.Msgs, s.Log())
				}
				if a, err := js.Publish(ctx, "s", []byte("next")); err != nil || a.Sequence != 501 {
					t.Errorf("the next message: %+v, %v", a, err)
				}
			})
		}
	}
}

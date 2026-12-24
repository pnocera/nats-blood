package natsd

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
)

// A process that is being started holds copies of the open sockets for a moment. A port that was found
// free must be free at once, also when servers are started at the same time.
func TestPortWhileStarting(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var starts sync.WaitGroup
	for range 4 {
		starts.Add(1)
		go func() {
			defer starts.Done()
			for {
				select {
				case <-stop:
					return
				default:
					exec.Command(self, "-test.run", "^$").Run()
				}
			}
		}()
	}
	taken := 0
	for range 3000 {
		p, free, err := Port()
		if err != nil {
			t.Fatal(err)
		}
		if l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p)); err != nil {
			taken++
		} else {
			l.Close()
		}
		free()
	}
	close(stop)
	starts.Wait()
	if taken > 0 {
		t.Errorf("%d of 3000 ports were still taken", taken)
	}
}

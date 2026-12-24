package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// server is the process under test. It is killed and started again on the same folder.
type server struct {
	path, config, log string
	store             string
	port, httpPort    int

	cmd    *exec.Cmd
	exited chan struct{}
	ready  chan struct{}
}

func newServer(path, dir string, port int, always bool) (*server, error) {
	s := &server{path: path, port: port, httpPort: port + 1, config: filepath.Join(dir, "server.conf"), log: filepath.Join(dir, "server.log"), store: filepath.Join(dir, "store")}
	sync := ""
	if always {
		sync = "\n  sync_interval: always"
	}
	// Only ever on the loopback address.
	text := fmt.Sprintf("listen: \"127.0.0.1:%d\"\nhttp: \"127.0.0.1:%d\"\njetstream {\n  store_dir: %q%s\n}\n",
		s.port, s.httpPort, filepath.ToSlash(s.store), sync)
	return s, os.WriteFile(s.config, []byte(text), 0o600)
}

// start does not wait until the server is ready.
func (s *server) start() error {
	log, err := os.OpenFile(s.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	s.cmd = exec.Command(s.path, "-c", s.config)
	endWithParent(s.cmd)
	out, err := s.cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := s.cmd.Start(); err != nil {
		return err
	}
	exited, ready, cmd := make(chan struct{}), make(chan struct{}), s.cmd
	s.exited, s.ready = exited, ready
	go func() {
		defer log.Close()
		in := bufio.NewReader(out)
		for told := false; ; {
			line, err := in.ReadString('\n')
			io.WriteString(log, line)
			if !told && strings.Contains(line, "Server is ready") {
				told = true
				close(ready)
			}
			if err != nil {
				break
			}
		}
		cmd.Wait()
		close(exited)
	}()
	return nil
}

func (s *server) waitReady(limit time.Duration) error {
	select {
	case <-s.ready:
		return nil
	case <-s.exited:
		return errors.New("the server ended while starting")
	case <-time.After(limit):
		return fmt.Errorf("the server is not ready after %v", limit)
	}
}

// kill ends the process without giving it a chance to do anything: SIGKILL or TerminateProcess.
func (s *server) kill() {
	if s.cmd == nil {
		return
	}
	s.cmd.Process.Kill()
	<-s.exited
}

// replacing waits until the server writes a file that is to replace others in one of the larger folders of
// the store. False when that does not happen within `limit`.
func (s *server) replacing(limit time.Duration) bool {
	size := map[string]int64{}
	filepath.WalkDir(s.store, func(path string, e os.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() {
			if info, err := e.Info(); err == nil {
				size[filepath.Dir(path)] += info.Size()
			}
		}
		return nil
	})
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(200 * time.Microsecond) {
		for dir, n := range size {
			if n < 1<<16 {
				continue
			}
			list, _ := os.ReadDir(dir)
			for _, e := range list {
				if strings.HasSuffix(e.Name(), ".tmp") {
					return true
				}
			}
		}
	}
	return false
}

func (s *server) running() bool {
	select {
	case <-s.exited:
		return false
	default:
		return true
	}
}

func (s *server) url() string { return fmt.Sprintf("nats://127.0.0.1:%d", s.port) }

func (s *server) healthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("http://127.0.0.1:%d/healthz", s.httpPort), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("/healthz: %d %s", resp.StatusCode, body)
	}
	return nil
}

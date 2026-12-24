// Package natsd starts and stops NATS server processes for the tests and the benchmark.
package natsd

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Server is a process started here. Nothing else is ever stopped.
type Server struct {
	Path string
	Port int
	Args []string
	TLS  *tls.Config // what clients need, set by who starts the server

	cmd    *exec.Cmd
	exited chan struct{}
	log    tail
}

var (
	portsMu sync.Mutex
	inUse   = map[int]bool{}
	lo, hi  = portRange()
)

// portRange reads NATS_PORTS ("first-last"), 14230-14249 by default.
func portRange() (int, int) {
	a, b, _ := strings.Cut(os.Getenv("NATS_PORTS"), "-")
	first, err1 := strconv.Atoi(a)
	last, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil || last < first {
		return 14230, 14249
	}
	return first, last
}

// takePort waits for a free port when the whole range is busy.
func takePort() (int, error) {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if p := findPort(); p != 0 {
			return p, nil
		}
	}
	return 0, fmt.Errorf("no free port in %d-%d", lo, hi)
}

func findPort() int {
	portsMu.Lock()
	defer portsMu.Unlock()
	for p := lo; p <= hi; p++ {
		if inUse[p] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err != nil {
			continue
		}
		l.Close()
		inUse[p] = true
		return p
	}
	return 0
}

func freePort(p int) {
	portsMu.Lock()
	delete(inUse, p)
	portsMu.Unlock()
}

// Port reserves a free port for another use, such as monitoring, until the returned function runs.
func Port() (int, func(), error) {
	p, err := takePort()
	return p, func() { freePort(p) }, err
}

// Start runs the binary on a free port, with more arguments if any, and waits until it sends INFO.
func Start(path string, args ...string) (*Server, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	port, err := takePort()
	if err != nil {
		return nil, err
	}
	s := &Server{Path: abs, Port: port, Args: args}
	if err := s.Restart(); err != nil {
		freePort(port)
		return nil, err
	}
	return s, nil
}

// Restart starts the process again on the same port, after Kill or a crash.
func (s *Server) Restart() error {
	if err := onlyLoopback(s.Args); err != nil {
		return err
	}
	cmd := exec.Command(s.Path, append([]string{"-a", "127.0.0.1", "-p", strconv.Itoa(s.Port)}, s.Args...)...)
	cmd.Stdout, cmd.Stderr = &s.log, &s.log
	prepare(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	adopt(cmd)
	exited := make(chan struct{})
	s.cmd, s.exited = cmd, exited
	go func() {
		cmd.Wait()
		close(exited)
	}()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if s.Dead() {
			return fmt.Errorf("%s exited at start: %v\n%s", s.Path, cmd.ProcessState, s.Log())
		}
		if answers(s.Addr()) {
			return nil
		}
	}
	s.Kill()
	return errors.New(s.Path + " did not send INFO within 15s\n" + s.Log())
}

func answers(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return false
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(c)
	c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := r.Peek(1); err != nil {
		// Silent, or gone: perhaps it waits for a handshake first.
		c.Close() // it counts for max_connections
		return answersTLS(addr)
	}
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := r.ReadString('\n')
	// A server whose max_connections is 0 may only have an error to say.
	if err != nil || !strings.HasPrefix(line, "INFO ") && !strings.HasPrefix(line, "-ERR ") {
		return false
	}
	c.(*net.TCPConn).CloseWrite()
	io.Copy(io.Discard, c) // until the server has forgotten this connection
	return true
}

func (s *Server) Addr() string { return fmt.Sprintf("127.0.0.1:%d", s.Port) }
func (s *Server) URL() string  { return "nats://" + s.Addr() }

// Log returns the end of what the process printed.
func (s *Server) Log() string {
	all := s.FullLog()
	return all[max(0, len(all)-4096):]
}

// FullLog returns everything the process printed, up to maxLog.
func (s *Server) FullLog() string { return s.log.String() }

const maxLog = 8 << 20

// Dead tells whether the process has exited.
func (s *Server) Dead() bool {
	select {
	case <-s.exited:
		return true
	default:
		return false
	}
}

// Kill ends the process and keeps the port for Restart.
func (s *Server) Kill() {
	s.cmd.Process.Kill()
	<-s.exited
}

// Stop ends the process and gives the port back.
func (s *Server) Stop() {
	s.Kill()
	freePort(s.Port)
}

type tail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if n := len(t.buf) - maxLog; n > 0 {
		t.buf = append(t.buf[:0], t.buf[n:]...)
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

func answersTLS(addr string) bool {
	d := &net.Dialer{Timeout: time.Second}
	c, err := tls.DialWithDialer(d, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		return false
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	line, _ := bufio.NewReader(c).ReadString('\n')
	return strings.HasPrefix(line, "INFO ")
}

// Bounce stops the process the way an operator does, and starts it again on the same port.
func (s *Server) Bounce() error {
	if err := interrupt(s.cmd); err != nil {
		return err
	}
	select {
	case <-s.exited:
	case <-time.After(15 * time.Second):
		return errors.New(s.Path + " does not stop when asked to\n" + s.Log())
	}
	return s.Restart()
}

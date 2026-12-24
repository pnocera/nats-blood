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
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	over   bool // the end of this process is known, and reported if it was not the right one
	log    tail
}

// Every process must live until Kill, Stop or End, and end as they want. ill lists those that did not.
var ill struct {
	sync.Mutex
	list []string
}

// Ill returns a line for each server that ended in another way than it should.
func Ill() []string {
	ill.Lock()
	defer ill.Unlock()
	return slices.Clone(ill.list)
}

// ended notes the end of the process, the wrong one unless `right`.
func (s *Server) ended(right bool, what string) error {
	if s.over {
		return nil
	}
	s.over = true
	if right {
		return nil
	}
	line := fmt.Sprintf("%s %s: %v", s.Path, what, s.cmd.ProcessState)
	ill.Lock()
	ill.list = append(ill.list, line)
	ill.Unlock()
	return fmt.Errorf("%s\n%s", line, s.Log())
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
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if p := findPort(); p != 0 {
			return p, nil
		}
	}
	return 0, fmt.Errorf("no free port in %d-%d", lo, hi)
}

func findPort() int {
	portsMu.Lock()
	defer portsMu.Unlock()
	syscall.ForkLock.RLock() // a process that starts now would hold a copy of the socket for a moment
	defer syscall.ForkLock.RUnlock()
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
	if s.cmd != nil {
		s.ended(false, "ended by itself")
	}
	cmd := exec.Command(s.Path, append([]string{"-a", "127.0.0.1", "-p", strconv.Itoa(s.Port)}, s.Args...)...)
	cmd.Stdout, cmd.Stderr = &s.log, &s.log
	prepare(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	adopt(cmd)
	exited := make(chan struct{})
	s.cmd, s.exited, s.over = cmd, exited, false
	go func() {
		cmd.Wait()
		close(exited)
	}()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if s.Dead() {
			s.over = true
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

// MayEnd says that the process may end by itself from now on, or has done so, and that it is no news.
func (s *Server) MayEnd() { s.over = true }

// Kill ends the process and keeps the port for Restart. The error tells that it had ended before.
func (s *Server) Kill() error {
	before := s.Dead()
	s.cmd.Process.Kill()
	<-s.exited
	return s.ended(!before && killed(s.cmd.ProcessState), "ended by itself")
}

// Stop kills the process and gives the port back.
func (s *Server) Stop() error {
	defer freePort(s.Port)
	return s.Kill()
}

// End asks the process to stop, with one of StopSignals, and wants the exit status 0.
func (s *Server) End(sig os.Signal) error {
	if s.Dead() {
		return s.ended(false, "ended by itself")
	}
	if err := interrupt(s.cmd, sig); err != nil {
		return err
	}
	select {
	case <-s.exited:
		return s.ended(s.cmd.ProcessState.Success(), fmt.Sprintf("did not stop as it should after %q", sig))
	case <-time.After(15 * time.Second):
		log := s.Log()
		s.Kill()
		return fmt.Errorf("%s does not stop after %q\n%s", s.Path, sig, log)
	}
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
	return errors.Join(s.End(StopSignals[0]), s.Restart())
}

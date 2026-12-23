package natsd

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
)

var (
	address  = regexp.MustCompile(`(?im)^[ \t{]*["']?(listen|host|net|https?|https?_port|monitor_port|prof_port|websocket|mqtt|cluster|gateway|leafnodes)["']?[ \t:={].*$`)
	loopback = regexp.MustCompile(`127\.0\.0\.1|::1`)
	open     = []string{"-a", "-addr", "-net", "-m", "-http_port", "-ms", "-https_port", "-profile"}
)

// onlyLoopback refuses arguments that could open a port on another address than 127.0.0.1 or ::1.
// Start gives -a itself. Such a port opens a firewall dialog on Windows.
func onlyLoopback(args []string) error {
	for i, a := range args {
		name, _, _ := strings.Cut(a, "=")
		if slices.Contains(open, strings.Replace(name, "--", "-", 1)) {
			return fmt.Errorf("%s may listen beyond the loopback address, use a configuration file", a)
		}
		if name != "-c" || i+1 == len(args) {
			continue
		}
		text, err := os.ReadFile(args[i+1])
		if err != nil {
			return err
		}
		for _, line := range address.FindAllString(string(text), -1) {
			if !loopback.MatchString(line) {
				return fmt.Errorf("configuration line without loopback address: %s", line)
			}
		}
	}
	return nil
}

// Package testredis gives tests a real Redis.
//
// If QUOTA_TEST_REDIS is set (CI does this with a service container) that
// address is used. Otherwise a redis container is started with `docker run`
// on a random host port and removed again by the returned stop function.
package testredis

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Start returns a host:port and a stop function. ok is false when neither an
// env address nor Docker is available.
func Start() (addr string, stop func(), ok bool) {
	if a := os.Getenv("QUOTA_TEST_REDIS"); a != "" {
		return a, func() {}, true
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return "", nil, false
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	name := "tenant-quota-test-" + hex.EncodeToString(b[:])
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name,
		"-p", "127.0.0.1::6379", "redis:7.4-alpine").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "docker run failed: %v\n%s", err, out)
		return "", nil, false
	}
	stop = func() { _ = exec.Command("docker", "rm", "-f", name).Run() }
	pout, err := exec.Command("docker", "port", name, "6379/tcp").Output()
	if err != nil {
		stop()
		return "", nil, false
	}
	// "127.0.0.1:49153" possibly followed by an IPv6 line.
	addr = strings.TrimSpace(strings.SplitN(string(pout), "\n", 2)[0])
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_, _ = c.Write([]byte("PING\r\n"))
			buf := make([]byte, 16)
			_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			n, _ := c.Read(buf)
			c.Close()
			if strings.HasPrefix(string(buf[:n]), "+PONG") {
				return addr, stop, true
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	return "", nil, false
}

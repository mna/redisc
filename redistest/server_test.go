package redistest

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestServerStartupFailure(t *testing.T) {
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not found in $PATH")
	}

	cmd := exec.Command("redis-server", "-")
	cmd.Dir = t.TempDir()
	cmd.Stdin = strings.NewReader("unknown-test-directive yes\n")
	var log bytes.Buffer
	_, err := startServer(t, cmd, getFreePort(t), &log)
	require.Error(t, err)
	require.Contains(t, err.Error(), "server exited")
	require.Contains(t, err.Error(), "unknown-test-directive")
	require.Contains(t, log.String(), "unknown-test-directive")
	require.NotNil(t, cmd.ProcessState)
}

func TestServerCleanup(t *testing.T) {
	var cmd *exec.Cmd
	t.Run("start", func(t *testing.T) {
		cmd, _ = StartServer(t, nil, "")
	})
	if cmd != nil {
		require.NotNil(t, cmd.ProcessState, "test cleanup must reap the server")
	}
}

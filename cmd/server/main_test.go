package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestServerRejectsInvalidMySQLDSN(t *testing.T) {
	const child = "GO_IM_TEST_INVALID_MYSQL_DSN"
	if os.Getenv(child) == "1" {
		main()
		return
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServerRejectsInvalidMySQLDSN$")
	cmd.Env = append(cmd.Environ(), child+"=1", "MYSQL_DSN=missing-database-separator")
	output, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("startup exit = %v, want status 1\n%s", err, output)
	}
	if !strings.Contains(string(output), "[boot] connect mysql failed:") {
		t.Fatalf("startup did not report a MySQL connection error:\n%s", output)
	}
}

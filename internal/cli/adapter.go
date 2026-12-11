package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/sdougbrown/cli-contract"
)

// Run executes an app with the CLI's output and exit-code conventions.
func Run(app *clicontract.App, args []string, stdout, stderr io.Writer) int {
	return clicontract.Run(app, adapter{}, args, stdout, stderr)
}

// adapter writes string results as plain lines and structured results
// as one JSON value, and maps usage-class failures to the usage exit
// code (2) and everything else to the operational code (1).
type adapter struct{}

func (adapter) ErrorResult(command string, err error) any {
	code := "operational"
	if isUsage(err) {
		code = "usage"
	}
	return map[string]any{
		"command": command,
		"status":  "error",
		"error":   map[string]any{"code": code, "message": err.Error()},
	}
}

func (adapter) Write(w io.Writer, result any) error {
	if s, ok := result.(string); ok {
		if s != "" {
			fmt.Fprintln(w, s)
		}
		return nil
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}

func (adapter) ExitCode(_ clicontract.Invocation, _ any, handlerErr error) int {
	if handlerErr != nil {
		if isUsage(handlerErr) {
			return 2
		}
		return clicontract.ExitOperational
	}
	return clicontract.ExitOK
}

// commandDeadline bounds every interactive (non-daemon) command. A server
// that accepts a request but never replies must not hang the command
// forever (apronws.Send blocks on the context).
const commandDeadline = 60 * time.Second

// Deadline decorates the run context before a handler runs. Interactive
// commands (post, history, rooms, watch, quiet, resume) get a finite
// deadline so a server that accepts a request but never replies cannot
// hang the command forever. The daemon is a Raw handler: the library
// never decorates a raw command's context, and Deadline explicitly leaves
// it unbounded so the long-running wake daemon is never cut off.
func (adapter) Deadline(ctx context.Context, inv clicontract.Invocation) (context.Context, context.CancelFunc) {
	if inv.Command == "daemon" {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, commandDeadline)
}

func (adapter) BeforeHandler(_ clicontract.Invocation, _ io.Writer) {}

func (adapter) Validate(_ clicontract.Invocation) error { return nil }

// isUsage reports whether the error is a caller error: a parse failure,
// a missing-config or bad-input cli.Error, or a room-resolution
// failure.
func isUsage(err error) bool {
	var usage *clicontract.UsageError
	var cliErr *Error
	var roomErr *RoomError
	switch {
	case errors.As(err, &usage):
		return true
	case errors.As(err, &cliErr):
		return cliErr.Class == ClassUsage
	case errors.As(err, &roomErr):
		return true
	}
	return false
}

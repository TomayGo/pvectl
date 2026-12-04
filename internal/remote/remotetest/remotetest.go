// Package remotetest provides a remote.Runner that runs nothing, for tests of
// the code that would otherwise ssh to a peer or call ha-manager.
package remotetest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
)

// Call is one command a test subject tried to run.
type Call struct {
	Name string
	Args []string
	// Stream is true for a Runner.Stream call, false for Runner.Run.
	Stream bool
	// Input is true for a Runner.RunInput call, and Stdin is what it was
	// given.
	Input bool
	Stdin []byte
}

// Line is the command as a single string, for matching in assertions.
func (c Call) Line() string { return strings.Join(append([]string{c.Name}, c.Args...), " ") }

// Script is the last argument: for an ssh call, the remote command.
func (c Call) Script() string {
	if len(c.Args) == 0 {
		return ""
	}
	return c.Args[len(c.Args)-1]
}

// Result is what a faked command printed and how it ended.
type Result struct {
	Stdout string
	Stderr string
	Err    error
}

// ExitError is an error that carries an exit status, as *exec.ExitError does,
// without needing a real process.
type ExitError struct{ Code int }

func (e *ExitError) Error() string { return fmt.Sprintf("exit status %d", e.Code) }

// ExitCode is what remote.Pool looks for.
func (e *ExitError) ExitCode() int { return e.Code }

// Exit is an *ExitError with the given status.
func Exit(code int) error { return &ExitError{Code: code} }

// Fake records every call and answers it with Answer. A nil Answer means every
// command succeeds silently.
type Fake struct {
	Answer func(Call) Result

	mu    sync.Mutex
	calls []Call
}

// Calls returns what has been run so far, in order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

func (f *Fake) answer(c Call) Result {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.mu.Unlock()
	if f.Answer == nil {
		return Result{}
	}
	return f.Answer(c)
}

func (f *Fake) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	r := f.answer(Call{Name: name, Args: args})
	return []byte(r.Stdout + r.Stderr), r.Err
}

func (f *Fake) Stream(ctx context.Context, stdout, stderr io.Writer, name string, args ...string) error {
	r := f.answer(Call{Name: name, Args: args, Stream: true})
	_, _ = io.WriteString(stdout, r.Stdout)
	_, _ = io.WriteString(stderr, r.Stderr)
	return r.Err
}

func (f *Fake) RunInput(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, []byte, error) {
	r := f.answer(Call{Name: name, Args: args, Input: true, Stdin: append([]byte(nil), stdin...)})
	return []byte(r.Stdout), []byte(r.Stderr), r.Err
}

// LocalShell is a Runner that executes the script of an `ssh` call with the
// local `sh -c`, ignoring the ssh options and the host: the "remote" machine
// is this one. It lets tests run the real remote scripts (perl and all)
// against a temporary directory. Intercept, if set, may answer a call instead
// -- to play a broken connection, say.
type LocalShell struct {
	Intercept func(Call) (Result, bool)

	mu    sync.Mutex
	calls []Call
}

// Calls returns what has been run so far, in order.
func (l *LocalShell) Calls() []Call {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Call(nil), l.calls...)
}

func (l *LocalShell) run(ctx context.Context, c Call, stdin []byte) (stdout, stderr []byte, err error) {
	l.mu.Lock()
	l.calls = append(l.calls, c)
	l.mu.Unlock()
	if l.Intercept != nil {
		if r, ok := l.Intercept(c); ok {
			return []byte(r.Stdout), []byte(r.Stderr), r.Err
		}
	}
	cmd := exec.CommandContext(ctx, "sh", "-c", c.Script())
	var out, errb bytes.Buffer
	cmd.Stdin = bytes.NewReader(stdin)
	cmd.Stdout, cmd.Stderr = &out, &errb
	err = cmd.Run()
	return out.Bytes(), errb.Bytes(), err
}

func (l *LocalShell) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	o, e, err := l.run(ctx, Call{Name: name, Args: args}, nil)
	return append(o, e...), err
}

func (l *LocalShell) Stream(ctx context.Context, stdout, stderr io.Writer, name string, args ...string) error {
	o, e, err := l.run(ctx, Call{Name: name, Args: args, Stream: true}, nil)
	_, _ = stdout.Write(o)
	_, _ = stderr.Write(e)
	return err
}

func (l *LocalShell) RunInput(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, []byte, error) {
	return l.run(ctx, Call{Name: name, Args: args, Input: true, Stdin: append([]byte(nil), stdin...)}, stdin)
}

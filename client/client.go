// Package client provides a context-aware HTTP client for the workflow coordinator.
// Clients may be shared by goroutines. The coordinator API assumes a trusted network.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Status is the workflow outcome or current phase.
type Status string

const (
	Pending   Status = "pending"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Canceled  Status = "canceled"
)

// APIError describes an unexpected HTTP response. Use errors.As to inspect it.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("coordinator HTTP %d: %s", e.StatusCode, e.Message)
}

// Client communicates with a single coordinator. Construct it with New.
type Client struct {
	base string
	http *http.Client
}

// New requires an absolute HTTP(S) URL and a positive per-request timeout.
func New(base string, timeout time.Duration) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("expected a coordinator HTTP(S) URL without credentials, query or fragment")
	}
	if timeout <= 0 {
		return nil, errors.New("request timeout must be positive")
	}
	return &Client{strings.TrimRight(base, "/"), &http.Client{Timeout: timeout,
		// A redirect could replay a submission at another endpoint.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) request(ctx context.Context, method, path string, body io.Reader, result any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	want := http.StatusOK
	if method == http.MethodPost {
		want = http.StatusAccepted
	}
	if res.StatusCode != want {
		data, err := io.ReadAll(io.LimitReader(res.Body, 4096))
		if err != nil {
			return err
		}
		var problem struct{ Error string }
		if json.Unmarshal(data, &problem) != nil || problem.Error == "" {
			problem.Error = strings.TrimSpace(string(data))
		}
		if problem.Error == "" {
			problem.Error = res.Status
		}
		return &APIError{res.StatusCode, problem.Error}
	}
	if result == nil {
		data, err := io.ReadAll(io.LimitReader(res.Body, 32))
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(data)) != "ok" {
			return errors.New("unexpected coordinator health response")
		}
		return nil
	}
	dec := json.NewDecoder(res.Body)
	if err := dec.Decode(result); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON responses")
		}
		return err
	}
	return nil
}

// Health checks liveness independently of storage readiness.
func (c *Client) Health(ctx context.Context) error {
	return c.request(ctx, http.MethodGet, "/healthz", nil, nil)
}

// Ready checks whether the coordinator is accepting work.
func (c *Client) Ready(ctx context.Context) error {
	return c.request(ctx, http.MethodGet, "/readyz", nil, nil)
}

// Submit sends a definition once. An interrupted request may still have committed.
func (c *Client) Submit(ctx context.Context, d Definition) (string, error) {
	data, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	var reply struct{ ID string }
	if err = c.request(ctx, http.MethodPost, "/workflows", bytes.NewReader(data), &reply); err != nil {
		return "", err
	}
	if reply.ID == "" {
		return "", errors.New("submission response missing execution ID")
	}
	return reply.ID, nil
}

// List returns execution summaries in coordinator order.
func (c *Client) List(ctx context.Context) ([]Execution, error) {
	var reply struct{ Executions []Execution }
	err := c.request(ctx, http.MethodGet, "/workflows", nil, &reply)
	if err != nil {
		return nil, err
	}
	if reply.Executions == nil {
		return nil, errors.New("missing executions array")
	}
	return reply.Executions, nil
}

// Workers returns session and capacity information in distributed mode.
func (c *Client) Workers(ctx context.Context) ([]WorkerInfo, error) {
	var reply struct{ Workers []WorkerInfo }
	err := c.request(ctx, http.MethodGet, "/workers", nil, &reply)
	if err != nil {
		return nil, err
	}
	if reply.Workers == nil {
		return nil, errors.New("missing workers array")
	}
	return reply.Workers, nil
}

func executionPath(id string) (string, error) {
	if strings.TrimSpace(id) == "" || id == "." || id == ".." {
		return "", errors.New("invalid execution ID")
	}
	return "/workflows/" + url.PathEscape(id), nil
}

// Get returns a snapshot including individual tasks and their latest attempts.
func (c *Client) Get(ctx context.Context, id string) (Execution, error) {
	path, err := executionPath(id)
	if err != nil {
		return Execution{}, err
	}
	var run Execution
	if err = c.request(ctx, http.MethodGet, path, nil, &run); err != nil {
		return Execution{}, err
	}
	if run.ID != id || run.Status == "" {
		return Execution{}, errors.New("invalid execution response")
	}
	return run, nil
}

// Cancel requests cancellation. Use Wait to observe the final outcome.
func (c *Client) Cancel(ctx context.Context, id string) error {
	path, err := executionPath(id)
	if err != nil {
		return err
	}
	var reply struct{ ID string }
	if err = c.request(ctx, http.MethodPost, path+"/cancel", nil, &reply); err != nil {
		return err
	}
	if reply.ID != id {
		return errors.New("invalid cancellation response")
	}
	return nil
}

// Wait polls immediately and then at interval until a terminal state or error.
// Failed and canceled runs are returned with a nil error. Set a context deadline
// to bound the entire wait. Stopping a wait leaves the execution running.
func (c *Client) Wait(ctx context.Context, id string, interval time.Duration) (Execution, error) {
	if interval <= 0 {
		return Execution{}, errors.New("poll interval must be positive")
	}
	for {
		run, err := c.Get(ctx, id)
		if err != nil {
			return Execution{}, err
		}
		switch run.Status {
		case Succeeded, Failed, Canceled:
			return run, nil
		case Pending, Running:
		default:
			return Execution{}, fmt.Errorf("unknown workflow status %q", run.Status)
		}
		select {
		case <-ctx.Done():
			return Execution{}, ctx.Err()
		case <-time.After(interval):
		}
	}
}

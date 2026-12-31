// Command dwe controls a workflow coordinator through its HTTP API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/client"
)

const help = `Usage: dwe [flags] command [argument]

  health        Check coordinator liveness
  ready         Check admission readiness
  submit FILE   Submit one JSON definition and print the execution ID
  list          List execution summaries
  get ID        Inspect an execution and its tasks
  wait ID       Wait for a terminal outcome (Ctrl+C stops polling only)
  cancel ID     Request cancellation
  workers       List connected workers in distributed mode

Examples:
  dwe submit examples/parallel.json
  dwe -json -wait-timeout 2m wait EXECUTION_ID

Flags (place before the command):`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("dwe", flag.ContinueOnError)
	base := flags.String("url", "http://127.0.0.1:8080", "coordinator URL")
	structured := flags.Bool("json", false, "print JSON")
	timeout := flags.Duration("timeout", 10*time.Second, "per-request timeout")
	wait := flags.Duration("wait-timeout", 5*time.Minute, "overall wait timeout")
	poll := flags.Duration("poll", 500*time.Millisecond, "wait polling interval")
	flags.SetOutput(stderr)
	flags.Usage = func() { fmt.Fprintln(flags.Output(), help); flags.PrintDefaults() }
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	command, arg := flags.Arg(0), flags.Arg(1)
	usage := func(msg string) int { fmt.Fprintln(stderr, "dwe:", msg, "(see dwe help)"); return 2 }
	switch command {
	case "help":
		flags.SetOutput(out)
		flags.Usage()
		return 0
	case "health", "ready", "workers", "list":
		if flags.NArg() != 1 {
			return usage(command + " takes no arguments")
		}
	case "submit", "get", "wait", "cancel":
		if flags.NArg() != 2 || strings.TrimSpace(arg) == "" {
			return usage(command + " requires one argument")
		}
	case "":
		flags.Usage()
		return 2
	default:
		return usage("unknown command " + command)
	}
	if *poll <= 0 || *wait <= 0 {
		return usage("wait timeout and polling interval must be positive")
	}
	c, err := client.New(*base, *timeout)
	if err != nil {
		return usage(err.Error())
	}

	var value any
	var text strings.Builder
	table := tabwriter.NewWriter(&text, 0, 4, 2, ' ', 0)
	code := 0
	switch command {
	case "health", "ready":
		if command == "health" {
			err = c.Health(ctx)
		} else {
			err = c.Ready(ctx)
		}
		value = map[string]string{"status": "ok"}
		fmt.Fprintln(table, command, "ok")
	case "submit":
		d, e := definition(arg)
		if e != nil {
			return usage(e.Error())
		}
		var id string
		id, err = c.Submit(ctx, d)
		value = map[string]string{"id": id}
		fmt.Fprintln(table, id)
	case "cancel":
		err = c.Cancel(ctx, arg)
		value = map[string]string{"id": arg}
		fmt.Fprintln(table, "Cancellation requested for", arg)
	case "list":
		var runs []client.Execution
		runs, err = c.List(ctx)
		value = map[string]any{"executions": runs}
		fmt.Fprintln(table, "EXECUTION\tWORKFLOW\tSTATUS\tCREATED")
		for _, r := range runs {
			fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", r.ID, r.WorkflowID, r.Status, r.CreatedAt.Format(time.RFC3339))
		}
	case "workers":
		var workers []client.WorkerInfo
		workers, err = c.Workers(ctx)
		value = map[string]any{"workers": workers}
		fmt.Fprintln(table, "WORKER\tBUSY/SLOTS\tTASK TYPES\tLAST HEARTBEAT")
		for _, w := range workers {
			fmt.Fprintf(table, "%s\t%d/%d\t%s\t%s\n", w.ID, len(w.Assignments), w.Capacity, strings.Join(w.Types, ","), w.LastHeartbeat.Format(time.RFC3339))
		}
	case "get", "wait":
		var r client.Execution
		if command == "get" {
			r, err = c.Get(ctx, arg)
		} else {
			waitCtx, cancel := context.WithTimeout(ctx, *wait)
			defer cancel()
			r, err = c.Wait(waitCtx, arg, *poll)
			if r.Status == client.Failed || r.Status == client.Canceled {
				code = 3
			}
		}
		value = r
		fmt.Fprintf(table, "Execution %s  Workflow %s  Status %s\n", r.ID, r.WorkflowID, r.Status)
		if r.ErrorMessage != "" {
			fmt.Fprintln(table, r.ErrorMessage)
		}
		fmt.Fprintln(table, "TASK\tSTATUS\tATTEMPT\tWORKER\tERROR")
		for _, t := range r.Tasks {
			fmt.Fprintf(table, "%s\t%s\t%d\t%s\t%s\n", t.TaskID, t.Status, t.Number, t.WorkerID, t.ErrorMessage)
		}
	}
	if err != nil {
		if *structured {
			json.NewEncoder(stderr).Encode(map[string]string{"error": err.Error()})
		} else {
			fmt.Fprintln(stderr, "dwe:", command, err)
		}
		if ctx.Err() != nil {
			return 130
		}
		return 1
	}
	if *structured {
		err = json.NewEncoder(out).Encode(value)
	} else {
		table.Flush()
		_, err = io.WriteString(out, text.String())
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return code
}

func definition(path string) (client.Definition, error) {
	var d client.Definition
	f, err := os.Open(path)
	if err != nil {
		return d, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return d, fmt.Errorf("%s: %w", path, err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return d, errors.New("expected one workflow definition")
	}
	return d, nil
}

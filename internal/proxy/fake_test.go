//lint:file-ignore SA1019 roots and logging stay supported until the 2026-07-28 window ends; ADR 0003 routes them

package proxy_test

// The fake Server: the test binary re-execs itself as a go-sdk mcp.Server on
// stdio (test harness design, issue #13). A servers.json entry points
// `command` at os.Args[0] and sets fakeEnv in its `env`.
//
// Startup flags (args):
//
//	--start-delay D    sleep D before serving
//	--fail-start       exit 1 before serving
//	--ignore-sigterm   ignore SIGTERM and stdin EOF (only SIGKILL stops it)
//	--spawn-child      start a grandchild in the same process group
//	--tools N          register N extra tools, tool_1 .. tool_N
//	--page-size N      page the lists N items at a time (nextCursor)
//	--prompts          register a prompt, so prompts are advertised
//	--fail-start-after N  exit 1 when the pid log already holds N starts
//	--subscribe        advertise resources/subscribe (and an empty resources list)
//	--slow-subscribe D resources/subscribe takes D to answer (with --subscribe)
//	--no-list-changed  advertise tools without listChanged (the SDK then never
//	                   emits tools/list_changed)
//	--poke             register the poke tool
//	--grow             register grow_1 .. grow_N, N the Starts already in the pid log,
//	                   so each Start lists one more tool than the last
//	--slow-list D      tools/list takes D longer ...
//	--slow-list-after N  ... but only in a process started when the pid log already
//	                   holds N starts (default 0: always)
//	--fail-list-after N  tools/list errors in a process started when the pid log
//	                   already holds N starts
//	--pidlog PATH      append "start <pid> <pgid>" (and "child <pid>")
//
// With --pidlog the fake also records what it received, one line each:
// "setlevel <pid> <level>", "subscribe <pid> <uri>", "unsubscribe <pid> <uri>"
// "cancelled <pid>" for a cancelled sleep, "roots_changed <pid>", and
// "running <pid>" when a sleep or sleep_deaf call starts (it is In flight),
// "listing <pid>" when a tools/list arrives and "listed <pid>" when it is answered.
//
// Tools:
//
//	echo{text}      returns text
//	count           returns 1, 2, 3 ... per process
//	sleep{ms}       sleeps, then returns (a cancel ends it early)
//	sleep_deaf{ms}  sleeps the whole time and ignores a cancel
//	progress{n,tag,ms}  n progress notifications with the call's token, message tag
//	log{text}       a logging/message notification at info level
//	notify_updated{uri}  resources/updated for a URI
//	crash           exits the process at once
//	poke            adds and removes a tool: tools/list_changed, list unchanged (--poke)
//	add_tool{name}  adds a tool (the SDK emits tools/list_changed)
//	ask_roots       roots/list to the client; returns the root URIs, or
//	                "error <code> <message>" when the client side failed it
//	ask_elicit{ms}  elicitation/create to the client (cancelled after ms when
//	                ms > 0); returns the action, or "error <code> <message>"

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const fakeEnv = "LAZY_MCP_FAKE_SERVER"

// fakeTools is how many tools the fake always registers (the list above).
const fakeTools = 11

type echoArgs struct {
	Text string `json:"text"`
}
type sleepArgs struct {
	MS int `json:"ms"`
}
type addToolArgs struct {
	Name string `json:"name"`
}
type none struct{}
type progressArgs struct {
	N   int    `json:"n"`
	Tag string `json:"tag"`
	MS  int    `json:"ms"`
}
type elicitArgs struct {
	MS int `json:"ms,omitempty"` // cancel the request after ms; 0 waits
}
type logArgs struct {
	Text string `json:"text"`
}
type uriArgs struct {
	URI string `json:"uri"`
}

// recordPath is the pid log, which also holds what the fake received.
var recordPath string

// record appends one received-event line to the pid log.
func record(kind string, rest ...any) {
	if recordPath == "" {
		return
	}
	line := fmt.Sprintf("%s %d", kind, os.Getpid())
	for _, r := range rest {
		line += fmt.Sprintf(" %v", r)
	}
	f, err := os.OpenFile(recordPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_, _ = f.WriteString(line + "\n")
	_ = f.Close()
}

// clientFailure renders a failed request to the client as tool text, so a
// test can assert the JSON-RPC code the Backend was answered with.
func clientFailure(err error) *mcp.CallToolResult {
	var je *jsonrpc.Error
	if errors.As(err, &je) {
		return text(fmt.Sprintf("error %d %s", je.Code, je.Message))
	}
	return text("error 0 " + err.Error())
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

func runFake(args []string) {
	fs := flag.NewFlagSet("fake", flag.ExitOnError)
	startDelay := fs.Duration("start-delay", 0, "")
	failStart := fs.Bool("fail-start", false, "")
	ignoreTerm := fs.Bool("ignore-sigterm", false, "")
	spawnChild := fs.Bool("spawn-child", false, "")
	nTools := fs.Int("tools", 0, "")
	pageSize := fs.Int("page-size", 0, "")
	prompts := fs.Bool("prompts", false, "")
	failAfter := fs.Int("fail-start-after", -1, "")
	pidlog := fs.String("pidlog", "", "")
	subscribe := fs.Bool("subscribe", false, "")
	noListChanged := fs.Bool("no-list-changed", false, "")
	poke := fs.Bool("poke", false, "")
	grow := fs.Bool("grow", false, "")
	slowSubscribe := fs.Duration("slow-subscribe", 0, "")
	slowList := fs.Duration("slow-list", 0, "")
	slowAfter := fs.Int("slow-list-after", 0, "")
	failListAfter := fs.Int("fail-list-after", -1, "")
	_ = fs.Parse(args)
	recordPath = *pidlog

	fmt.Fprintln(os.Stderr, "fake: booting")
	if *ignoreTerm {
		signal.Ignore(syscall.SIGTERM)
	}
	if *failStart {
		fmt.Fprintln(os.Stderr, "fake: failing start on request")
		os.Exit(1)
	}
	if *failAfter >= 0 && *pidlog != "" {
		prior, _ := os.ReadFile(*pidlog)
		if strings.Count(string(prior), "start ") >= *failAfter {
			fmt.Fprintln(os.Stderr, "fake: failing a later start on request")
			os.Exit(1)
		}
	}
	time.Sleep(*startDelay)

	priorStarts := 0
	if *pidlog != "" {
		prior, _ := os.ReadFile(*pidlog)
		priorStarts = strings.Count(string(prior), "start ")
	}

	if *pidlog != "" {
		line := fmt.Sprintf("start %d %d\n", os.Getpid(), syscall.Getpgrp())
		if *spawnChild {
			child := exec.Command("sleep", "3600")
			if err := child.Start(); err != nil {
				fmt.Fprintln(os.Stderr, "fake: spawn child:", err)
				os.Exit(1)
			}
			line += fmt.Sprintf("child %d\n", child.Process.Pid)
		}
		f, err := os.OpenFile(*pidlog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fake: pidlog:", err)
			os.Exit(1)
		}
		_, _ = f.WriteString(line)
		_ = f.Close()
	}

	sopts := &mcp.ServerOptions{PageSize: *pageSize}
	if *noListChanged {
		sopts.Capabilities = &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	}
	sopts.RootsListChangedHandler = func(context.Context, *mcp.RootsListChangedRequest) {
		record("roots_changed")
	}
	if *subscribe {
		sopts.HasResources = true
		sopts.SubscribeHandler = func(_ context.Context, r *mcp.SubscribeRequest) error {
			record("subscribe", r.Params.URI)
			time.Sleep(*slowSubscribe)
			return nil
		}
		sopts.UnsubscribeHandler = func(_ context.Context, r *mcp.UnsubscribeRequest) error {
			record("unsubscribe", r.Params.URI)
			return nil
		}
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "fake", Version: "0.0.1"}, sopts)
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" {
				record("listing")
				defer record("listed")
				if *failListAfter >= 0 && priorStarts >= *failListAfter {
					return nil, errors.New("tools/list failed on request")
				}
				if priorStarts >= *slowAfter {
					select {
					case <-time.After(*slowList):
					case <-ctx.Done():
					}
				}
			}
			if method == "tools/call" {
				record("toolcall")
			}
			if p, ok := req.GetParams().(*mcp.SetLoggingLevelParams); ok && method == "logging/setLevel" {
				record("setlevel", p.Level)
			}
			return next(ctx, method, req)
		}
	})
	if *prompts {
		srv.AddPrompt(&mcp.Prompt{Name: "greet", Description: "say hi"},
			func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
				return &mcp.GetPromptResult{Messages: []*mcp.PromptMessage{{Role: "user", Content: &mcp.TextContent{Text: "hi"}}}}, nil
			})
	}
	mcp.AddTool(srv, &mcp.Tool{Name: "echo", Description: "echo text"},
		func(_ context.Context, _ *mcp.CallToolRequest, in echoArgs) (*mcp.CallToolResult, none, error) {
			return text(in.Text), none{}, nil
		})
	var n atomic.Int64
	mcp.AddTool(srv, &mcp.Tool{Name: "count", Description: "per-process counter"},
		func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
			return text(fmt.Sprint(n.Add(1))), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "sleep", Description: "sleep ms"},
		func(ctx context.Context, _ *mcp.CallToolRequest, in sleepArgs) (*mcp.CallToolResult, none, error) {
			record("running") // the request reached this Backend: it is In flight
			select {
			case <-time.After(time.Duration(in.MS) * time.Millisecond):
			case <-ctx.Done():
				record("cancelled")
			}
			return text("slept"), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "sleep_deaf", Description: "sleep ms, ignoring a cancel"},
		func(_ context.Context, _ *mcp.CallToolRequest, in sleepArgs) (*mcp.CallToolResult, none, error) {
			record("running")
			time.Sleep(time.Duration(in.MS) * time.Millisecond)
			return text("slept"), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "progress", Description: "progress notifications"},
		func(ctx context.Context, req *mcp.CallToolRequest, in progressArgs) (*mcp.CallToolResult, none, error) {
			tok := req.Params.GetProgressToken()
			for i := 1; i <= in.N; i++ {
				err := req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok, Progress: float64(i), Total: float64(in.N), Message: in.Tag,
				})
				if err != nil {
					return nil, none{}, err
				}
				time.Sleep(time.Duration(in.MS) * time.Millisecond)
			}
			return text(fmt.Sprint(tok)), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "log", Description: "logging/message at info"},
		func(ctx context.Context, req *mcp.CallToolRequest, in logArgs) (*mcp.CallToolResult, none, error) {
			err := req.Session.Log(ctx, &mcp.LoggingMessageParams{Level: "info", Logger: "fake", Data: in.Text})
			if err != nil {
				return nil, none{}, err
			}
			return text("logged"), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "notify_updated", Description: "resources/updated"},
		func(ctx context.Context, _ *mcp.CallToolRequest, in uriArgs) (*mcp.CallToolResult, none, error) {
			if err := srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: in.URI}); err != nil {
				return nil, none{}, err
			}
			return text("notified"), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "crash", Description: "exit the process"},
		func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
			os.Exit(3)
			return nil, none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "add_tool", Description: "add a tool"},
		func(_ context.Context, _ *mcp.CallToolRequest, in addToolArgs) (*mcp.CallToolResult, none, error) {
			mcp.AddTool(srv, &mcp.Tool{Name: in.Name, Description: "added"},
				func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
					return text("added"), none{}, nil
				})
			return text("added " + in.Name), none{}, nil
		})
	if *poke {
		mcp.AddTool(srv, &mcp.Tool{Name: "poke", Description: "list_changed without a change"},
			func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
				mcp.AddTool(srv, &mcp.Tool{Name: "poked", Description: "temporary"},
					func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
						return text("poked"), none{}, nil
					})
				srv.RemoveTools("poked")
				return text("poked"), none{}, nil
			})
	}
	mcp.AddTool(srv, &mcp.Tool{Name: "ask_roots", Description: "roots/list to the client"},
		func(ctx context.Context, req *mcp.CallToolRequest, _ none) (*mcp.CallToolResult, none, error) {
			res, err := req.Session.ListRoots(ctx, nil)
			if err != nil {
				return clientFailure(err), none{}, nil
			}
			var uris []string
			for _, r := range res.Roots {
				uris = append(uris, r.URI)
			}
			return text(strings.Join(uris, ",")), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "ask_elicit", Description: "elicit from the client"},
		func(ctx context.Context, req *mcp.CallToolRequest, in elicitArgs) (*mcp.CallToolResult, none, error) {
			if in.MS > 0 { // give up on the client after ms, which cancels the request
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Duration(in.MS)*time.Millisecond)
				defer cancel()
			}
			res, err := req.Session.Elicit(ctx, &mcp.ElicitParams{Message: "ok?"})
			if err != nil {
				return clientFailure(err), none{}, nil
			}
			return text(res.Action), none{}, nil
		})
	if *grow { // the list differs on every Start: grow_1 .. grow_<earlier Starts>
		for i := 1; i <= priorStarts; i++ {
			mcp.AddTool(srv, &mcp.Tool{Name: fmt.Sprintf("grow_%d", i), Description: "grown"},
				func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
					return text("grown"), none{}, nil
				})
		}
	}
	for i := 1; i <= *nTools; i++ {
		mcp.AddTool(srv, &mcp.Tool{Name: fmt.Sprintf("tool_%d", i), Description: "filler"},
			func(context.Context, *mcp.CallToolRequest, none) (*mcp.CallToolResult, none, error) {
				return text("filler"), none{}, nil
			})
	}

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		fmt.Fprintln(os.Stderr, "fake: run:", err)
	}
	if *ignoreTerm {
		time.Sleep(time.Hour) // stdin EOF is ignored too: only SIGKILL ends this process
	}
}

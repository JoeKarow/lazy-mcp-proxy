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
//	--pidlog PATH      append "start <pid> <pgid>" (and "child <pid>")
//
// Tools:
//
//	echo{text}      returns text
//	count           returns 1, 2, 3 ... per process
//	sleep{ms}       sleeps, then returns
//	crash           exits the process at once
//	add_tool{name}  adds a tool (the SDK emits tools/list_changed)
//	ask_roots       roots/list to the client; returns the root URIs
//	ask_elicit      elicitation/create to the client; returns the action

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const fakeEnv = "LAZY_MCP_FAKE_SERVER"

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
	_ = fs.Parse(args)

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

	srv := mcp.NewServer(&mcp.Implementation{Name: "fake", Version: "0.0.1"}, &mcp.ServerOptions{PageSize: *pageSize})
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
			select {
			case <-time.After(time.Duration(in.MS) * time.Millisecond):
			case <-ctx.Done():
			}
			return text("slept"), none{}, nil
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
	mcp.AddTool(srv, &mcp.Tool{Name: "ask_roots", Description: "roots/list to the client"},
		func(ctx context.Context, req *mcp.CallToolRequest, _ none) (*mcp.CallToolResult, none, error) {
			res, err := req.Session.ListRoots(ctx, nil) //lint:ignore SA1019 roots stay supported until the 2026-07-28 window ends; ADR 0003 routes them
			if err != nil {
				return nil, none{}, err
			}
			var uris []string
			for _, r := range res.Roots {
				uris = append(uris, r.URI)
			}
			return text(strings.Join(uris, ",")), none{}, nil
		})
	mcp.AddTool(srv, &mcp.Tool{Name: "ask_elicit", Description: "elicit from the client"},
		func(ctx context.Context, req *mcp.CallToolRequest, _ none) (*mcp.CallToolResult, none, error) {
			res, err := req.Session.Elicit(ctx, &mcp.ElicitParams{Message: "ok?"})
			if err != nil {
				return nil, none{}, err
			}
			return text(res.Action), none{}, nil
		})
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

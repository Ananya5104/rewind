// Command rewind is the command-line client for a Rewind server.
//
//	rewind start <workflow-type> [input-json] [--queue q] [--id run-id] [--wait]
//	rewind list [--status s] [--type t] [--limit n]
//	rewind show <run-id>
//	rewind signal <run-id> <name> [payload-json]
//	rewind cancel <run-id> [reason]
//
// The server address comes from --addr or REWIND_ADDRESS (default localhost:7233).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "rewind/gen/rewindv1"
)

const usage = `usage:
  rewind start <workflow-type> [input-json] [--queue q] [--id run-id] [--wait]
  rewind list [--status s] [--type t] [--limit n]
  rewind show <run-id>
  rewind signal <run-id> <name> [payload-json]
  rewind cancel <run-id> [reason]
  rewind fork <run-id> --at <command> [--output json]
  rewind archive --older-than 24h [--batch 1000]
  rewind health
flags common to all commands: --addr host:port (default $REWIND_ADDRESS or localhost:7233)`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "rewind:", err)
		os.Exit(1)
	}
}

// parse splits args into positionals and flags (flags may appear anywhere).
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		args = fs.Args()
		if len(args) > 0 {
			pos = append(pos, args[0])
			args = args[1:]
		}
	}
	return pos, nil
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	cmd, args := args[0], args[1:]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	defAddr := os.Getenv("REWIND_ADDRESS")
	if defAddr == "" {
		defAddr = "localhost:7233"
	}
	addr := fs.String("addr", defAddr, "server address")
	queue := fs.String("queue", "", "task queue")
	id := fs.String("id", "", "run id")
	wait := fs.Bool("wait", false, "wait for the run to finish")
	statusF := fs.String("status", "", "filter by status")
	typeF := fs.String("type", "", "filter by workflow type")
	limit := fs.Int("limit", 20, "max runs")
	at := fs.Int("at", -1, "fork: command position to rewind to")
	olderThan := fs.Duration("older-than", 24*time.Hour, "archive: finished runs older than this")
	batch := fs.Int("batch", 1000, "archive: runs per transaction")
	output := fs.String("output", "", "fork: edited result for that step (JSON); omit to re-run it")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	c := pb.NewRewindClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch cmd {
	case "start":
		if len(pos) < 1 {
			return errors.New(usage)
		}
		input := "null"
		if len(pos) > 1 {
			input = pos[1]
		}
		resp, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: pos[0], InputJson: input, TaskQueue: *queue, RunId: *id})
		if err != nil {
			return err
		}
		fmt.Println(resp.RunId)
		if *wait {
			return waitRun(c, resp.RunId)
		}
	case "fork":
		if len(pos) != 1 || *at < 0 {
			return errors.New(usage)
		}
		resp, err := c.ForkRun(ctx, &pb.ForkRunRequest{SourceRunId: pos[0], CommandId: int32(*at),
			Edit: *output != "", OutputJson: *output})
		if err != nil {
			return err
		}
		fmt.Println(resp.RunId)
		if *wait {
			return waitRun(c, resp.RunId)
		}
	case "archive":
		total := 0
		for {
			resp, err := c.ArchiveRuns(ctx, &pb.ArchiveRunsRequest{
				OlderThanSeconds: int64(olderThan.Seconds()), BatchSize: int32(*batch)})
			if err != nil {
				return err
			}
			total += int(resp.Archived)
			if resp.Archived == 0 {
				break
			}
		}
		fmt.Printf("archived %d runs\n", total)
	case "health":
		// Used as the container healthcheck: succeeds when the API answers.
		_, err := c.ListRuns(ctx, &pb.ListRunsRequest{Limit: 1})
		return err
	case "list":
		resp, err := c.ListRuns(ctx, &pb.ListRunsRequest{Status: *statusF, WorkflowType: *typeF, Limit: int32(*limit)})
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "RUN ID\tTYPE\tSTATUS\tCREATED\tERROR")
		for _, r := range resp.Runs {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", r.Id, r.WorkflowType, r.Status, short(r.CreatedAt), trunc(r.Error, 60))
		}
		return tw.Flush()
	case "show":
		if len(pos) != 1 {
			return errors.New(usage)
		}
		return show(ctx, c, pos[0])
	case "signal":
		if len(pos) < 2 {
			return errors.New(usage)
		}
		payload := "null"
		if len(pos) > 2 {
			payload = pos[2]
		}
		_, err := c.SignalWorkflow(ctx, &pb.SignalWorkflowRequest{RunId: pos[0], Name: pos[1], PayloadJson: payload})
		return err
	case "cancel":
		if len(pos) < 1 {
			return errors.New(usage)
		}
		_, err := c.CancelWorkflow(ctx, &pb.CancelWorkflowRequest{RunId: pos[0], Reason: strings.Join(pos[1:], " ")})
		return err
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
	return nil
}

func show(ctx context.Context, c pb.RewindClient, id string) error {
	r, err := c.GetRun(ctx, &pb.GetRunRequest{RunId: id})
	if err != nil {
		return err
	}
	h, err := c.GetHistory(ctx, &pb.GetHistoryRequest{RunId: id})
	if err != nil {
		return err
	}
	run := r.Run
	fmt.Printf("run      %s\ntype     %s\nqueue    %s\nstatus   %s\ninput    %s\n", run.Id, run.WorkflowType, run.TaskQueue, run.Status, run.InputJson)
	if run.ResultJson != "" {
		fmt.Printf("result   %s\n", run.ResultJson)
	}
	if run.Error != "" {
		fmt.Printf("error    %s\n", run.Error)
	}
	fmt.Println()
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	if run.ForkedFrom != "" {
		fmt.Printf("fork of %s at command %d\n\n", run.ForkedFrom, run.ForkedAtCommand)
	}
	fmt.Fprintln(tw, "SEQ\tTIME\tEVENT\tCMD\tNAME\tTOKEN\tORIGIN\tPAYLOAD")
	for _, e := range h.Events {
		cmd := "-"
		if e.CommandId >= 0 {
			cmd = fmt.Sprint(e.CommandId)
		}
		origin := "-"
		if e.Edited {
			origin = "edited"
		} else if e.SourceRunId != "" {
			origin = fmt.Sprintf("copied #%d", e.SourceSeq)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%d\t%s\t%s\n", e.Seq, short(e.CreatedAt), e.Type, cmd, e.Name, e.LeaseToken, origin, trunc(e.PayloadJson, 70))
	}
	return tw.Flush()
}

func waitRun(c pb.RewindClient, id string) error {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		r, err := c.GetRun(ctx, &pb.GetRunRequest{RunId: id})
		cancel()
		if err == nil && r.Run.Status != "running" {
			fmt.Printf("%s %s\n", r.Run.Status, firstNonEmpty(r.Run.ResultJson, r.Run.Error))
			if r.Run.Status != "completed" {
				return fmt.Errorf("run %s", r.Run.Status)
			}
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func short(ts string) string {
	if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
		return t.Local().Format("15:04:05.000")
	}
	return ts
}

func trunc(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}

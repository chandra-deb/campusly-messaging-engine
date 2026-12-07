// Command f3load is the F3 open-loop generator and WebSocket reader.
//
// It is a measurement client, not part of the messaging runtime. It never
// writes message bodies to logs and never sends on a socket.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"campusly.dev/messaging/internal/f3"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "send":
		run("send", os.Args[2:], f3.LoadConfig, f3.RunSend)
	case "read":
		run("read", os.Args[2:], f3.LoadConfig, f3.RunRead)
	case "trial":
		run("trial", os.Args[2:], f3.LoadTrialConfig, f3.RunTrial)
	default:
		usage()
	}
}

func run(name string, args []string, load func(string) (*f3.Config, error), fn func(context.Context, *f3.Config, string) error) {
	flags := flag.NewFlagSet(name, flag.ExitOnError)
	configPath := flags.String("config", "", "private run config file")
	outDir := flags.String("out", "", "immutable run directory")
	_ = flags.Parse(args)
	if *configPath == "" || *outDir == "" {
		flags.Usage()
		os.Exit(2)
	}
	cfg, err := load(*configPath)
	if err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	readerCount := len(cfg.Readers)
	for _, room := range cfg.Rooms {
		readerCount += len(room.Readers)
	}
	log.Printf("%s: run=%s rep=%d readers=%d rate=%.3f", name, cfg.RunID, cfg.Rep, readerCount, cfg.Workload.OfferedRatePerSecond)
	if err := fn(ctx, cfg, *outDir); err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	log.Printf("%s: done", name)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: f3load send|read|trial --config PATH --out DIR")
	os.Exit(2)
}

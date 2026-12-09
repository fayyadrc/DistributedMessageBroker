// Command relay-broker runs the Relay message broker.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	addr := flag.String("addr", ":9092", "TCP address for client connections")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *addr); err != nil {
		slog.Error("broker stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	slog.Info("listening", "addr", ln.Addr().String())

	// shortcut: connections are not accepted yet; the accept loop arrives in milestone 1.3.
	<-ctx.Done()
	slog.Info("shutting down")
	return ln.Close()
}

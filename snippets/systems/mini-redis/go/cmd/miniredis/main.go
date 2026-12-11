package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	miniredis "github.com/pKalaga/tinkerbox/snippets/systems/mini-redis/go"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "TCP listen address for RESP2 clients (redis-cli -p 6380)")
	dir := flag.String("dir", "./miniredis-data", "Directory storing wal.log")
	fsyncFlag := flag.String("fsync", "everysec", "WAL fsync policy: always | everysec | no")
	flag.Parse()

	policy, err := miniredis.ParseFsyncPolicy(*fsyncFlag)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	engine, err := miniredis.Open(miniredis.Config{
		Dir:         *dir,
		FsyncPolicy: policy,
	})
	if err != nil {
		log.Fatalf("open engine: %v", err)
	}

	rec := engine.Recovery()
	fmt.Printf("Mini-Redis ready on %s (dir=%s, fsync=%s)\n", *addr, *dir, policy)
	fmt.Printf("WAL recovery: replayed=%d expired_skipped=%d torn_tail_repaired=%t valid_bytes=%d\n",
		rec.RecordsReplayed, rec.ExpiredSkipped, rec.TornTailRepaired, rec.ValidBytes)

	srv := miniredis.NewServer(engine)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Println("\nShutting down gracefully (flushing WAL)...")
		_ = srv.Close()
		_ = engine.Close()
	}()

	if err := srv.ListenAndServe(*addr); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

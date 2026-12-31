/*
   telax-node
   internal/infrastructure/watcher/fswatcher.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package watcher monitors shared node folders and triggers incremental L1/L2 media & model indexing.
package watcher

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FileStamp tracks file modification timestamp and byte length to detect incremental changes without re-hashing unchanged files.
type FileStamp struct {
	ModUnixNano int64
	SizeBytes   int64
}

// Watcher periodically inspects rootDir and invokes onChanged only for newly added or modified files.
type Watcher struct {
	rootDir  string
	interval time.Duration
	seen     map[string]FileStamp
}

// New constructs an incremental folder watcher.
func New(rootDir string, interval time.Duration) *Watcher {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &Watcher{
		rootDir:  rootDir,
		interval: interval,
		seen:     make(map[string]FileStamp),
	}
}

// ScanOnce inspects rootDir once and fires onChanged for any new or modified regular file.
func (w *Watcher) ScanOnce(ctx context.Context, onChanged func(ctx context.Context, path string)) error {
	if w.rootDir == "" {
		return nil
	}
	entries, err := os.ReadDir(w.rootDir)
	if err != nil {
		return err
	}
	for _, de := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name := de.Name()
		if de.IsDir() || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".part") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		full := filepath.Join(w.rootDir, name)
		info, err := de.Info()
		if err != nil {
			continue
		}
		stamp := FileStamp{ModUnixNano: info.ModTime().UnixNano(), SizeBytes: info.Size()}
		if prev, ok := w.seen[full]; ok && prev == stamp {
			continue
		}
		w.seen[full] = stamp
		onChanged(ctx, full)
	}
	return nil
}

// Run loops ScanOnce until ctx is cancelled.
func (w *Watcher) Run(ctx context.Context, onChanged func(ctx context.Context, path string)) {
	_ = w.ScanOnce(ctx, onChanged)
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = w.ScanOnce(ctx, onChanged)
		}
	}
}

/*
   telax-node
   internal/infrastructure/p2p/seeder.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package p2p implements HTTP 206 Range blob seeding and multi-peer 16 MiB chunked downloading.
package p2p

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shezw/telax-proto/cas"
	"github.com/shezw/telax-proto/errs"
	"github.com/shezw/telax-proto/protocol"
)

// SharedEntry records a local file indexed for LAN P2P seeding.
type SharedEntry struct {
	LogicalName string
	LocalPath   string
	Kind        string
	Manifest    cas.Manifest
}

// Seeder indexes local shared directories and serves verified HTTP 206 Partial Content streams.
type Seeder struct {
	mu      sync.RWMutex
	bySHA   map[string]SharedEntry
	chunkSz int64
}

// NewSeeder creates a P2P seeder using chunkSz (defaults to cas.DefaultChunkSize = 16 MiB).
func NewSeeder(chunkSz int64) *Seeder {
	if chunkSz <= 0 {
		chunkSz = cas.DefaultChunkSize
	}
	return &Seeder{
		bySHA:   make(map[string]SharedEntry),
		chunkSz: chunkSz,
	}
}

// IndexFile computes the 16 MiB chunk manifest of path and registers it for LAN Range serving.
func (s *Seeder) IndexFile(path, kind string) (SharedEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return SharedEntry{}, errs.Wrap(errs.CodeNotFound, "open shared file", err)
	}
	defer f.Close()

	mf, err := cas.BuildManifest(f, s.chunkSz)
	if err != nil {
		return SharedEntry{}, err
	}
	entry := SharedEntry{
		LogicalName: filepath.Base(path),
		LocalPath:   path,
		Kind:        kind,
		Manifest:    mf,
	}
	s.mu.Lock()
	s.bySHA[mf.BlobSHA256] = entry
	s.mu.Unlock()
	return entry, nil
}

// Entries returns a snapshot of all indexed blobs available for seeding on this node.
func (s *Seeder) Entries() []SharedEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]SharedEntry, 0, len(s.bySHA))
	for _, e := range s.bySHA {
		out = append(out, e)
	}
	return out
}

// ServeHTTP handles GET /p2p/blobs/{sha256} with full HTTP 206 Range streaming for P2P chunks and video playback.
func (s *Seeder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	sha := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/p2p/blobs/"))
	s.mu.RLock()
	entry, ok := s.bySHA[sha]
	s.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}

	f, err := os.Open(entry.LocalPath)
	if err != nil {
		http.Error(w, "blob unavailable", http.StatusNotFound)
		return
	}
	defer f.Close()

	total := entry.Manifest.TotalBytes
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("ETag", `"`+entry.Manifest.BlobSHA256+`"`)

	rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHdr == "" {
		w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.Copy(w, f)
		}
		return
	}

	br, err := cas.ParseHTTPByteRange(rangeHdr, total)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
		http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if _, err := f.Seek(br.Start, io.SeekStart); err != nil {
		http.Error(w, "seek failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Range", br.ContentRangeHeader(total))
	w.Header().Set("Content-Length", strconv.FormatInt(br.Length(), 10))
	w.WriteHeader(http.StatusPartialContent)
	if r.Method == http.MethodGet {
		_, _ = io.CopyN(w, f, br.Length())
	}
}

// PullFromPeers downloads manifest chunks concurrently across LAN peer seeders, verifying every chunk SHA-256.
func PullFromPeers(ctx context.Context, mf cas.Manifest, peers []protocol.PeerSource, destPath string, concurrency int) error {
	if len(peers) == 0 {
		return errs.New(errs.CodeNotFound, "no online peer seeders available for blob "+mf.BlobSHA256)
	}
	if concurrency <= 0 {
		concurrency = 4
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return errs.Wrap(errs.CodeInternal, "create destination directory", err)
	}
	tmpPath := destPath + ".part"
	outFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "open temporary part file", err)
	}
	defer func() {
		_ = outFile.Close()
	}()
	if err := outFile.Truncate(mf.TotalBytes); err != nil {
		return errs.Wrap(errs.CodeInternal, "preallocate destination file", err)
	}

	client := &http.Client{Timeout: 60 * time.Second}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan cas.ChunkMeta, len(mf.Chunks))
	for _, c := range mf.Chunks {
		jobs <- c
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		firstErr error
		errOnce  sync.Once
	)
	recordErr := func(e error) {
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for chunk := range jobs {
				if ctx.Err() != nil {
					return
				}
				if chunk.Size == 0 {
					continue
				}
				peer := peers[chunk.Index%len(peers)]
				data, err := fetchVerifiedChunk(ctx, client, peer, mf.BlobSHA256, chunk)
				if err != nil {
					recordErr(err)
					return
				}
				if _, err := outFile.WriteAt(data, chunk.Offset); err != nil {
					recordErr(errs.Wrap(errs.CodeInternal, "write chunk at offset", err))
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		_ = os.Remove(tmpPath)
		return firstErr
	}
	if err := outFile.Sync(); err != nil {
		return errs.Wrap(errs.CodeInternal, "fsync downloaded blob", err)
	}
	if err := outFile.Close(); err != nil {
		return errs.Wrap(errs.CodeInternal, "close downloaded blob", err)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return errs.Wrap(errs.CodeInternal, "commit downloaded blob", err)
	}
	return nil
}

func fetchVerifiedChunk(ctx context.Context, client *http.Client, peer protocol.PeerSource, blobSHA string, chunk cas.ChunkMeta) ([]byte, error) {
	url := strings.TrimRight(peer.P2PEndpoint, "/") + "/p2p/blobs/" + blobSHA
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, errs.Wrap(errs.CodeInternal, "build chunk request", err)
	}
	br := cas.ByteRange{Start: chunk.Offset, End: chunk.Offset + chunk.Size - 1}
	req.Header.Set("Range", br.RequestHeader())
	if peer.ReadToken != "" {
		req.Header.Set("Authorization", "Bearer "+peer.ReadToken)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, errs.Wrap(errs.CodeInternal, "pull chunk from peer "+peer.NodeID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return nil, errs.New(errs.CodeInternal, fmt.Sprintf("peer %s returned HTTP %d", peer.NodeID, resp.StatusCode))
	}
	buf, err := io.ReadAll(io.LimitReader(resp.Body, chunk.Size+1))
	if err != nil {
		return nil, errs.Wrap(errs.CodeInternal, "read peer chunk body", err)
	}
	if int64(len(buf)) != chunk.Size {
		return nil, errs.New(errs.CodeChecksumMismatch, "peer chunk byte length mismatch")
	}
	sum := sha256.Sum256(buf)
	if hex.EncodeToString(sum[:]) != chunk.SHA256 {
		return nil, errs.New(errs.CodeChecksumMismatch, fmt.Sprintf("chunk %d sha256 mismatch from peer %s", chunk.Index, peer.NodeID))
	}
	return buf, nil
}

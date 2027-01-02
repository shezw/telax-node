/*
   telax-node
   internal/infrastructure/p2p/seeder.go    2027-01-01
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package p2p implements HTTP 206 Range blob seeding, node-enforced resource directory ceilings, and multi-peer chunked downloading.
package p2p

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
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

// Seeder indexes local shared directories, serves HTTP 206 streams, and physically enforces per-directory MaxPermission ceilings.
type Seeder struct {
	mu      sync.RWMutex
	bySHA   map[string]SharedEntry
	dirs    map[string]protocol.NodeResourceDir
	dirList []string
	chunkSz int64
}

// NewSeeder creates a P2P seeder using chunkSz (defaults to cas.DefaultChunkSize = 16 MiB).
func NewSeeder(chunkSz int64) *Seeder {
	if chunkSz <= 0 {
		chunkSz = cas.DefaultChunkSize
	}
	return &Seeder{
		bySHA:   make(map[string]SharedEntry),
		dirs:    make(map[string]protocol.NodeResourceDir),
		chunkSz: chunkSz,
	}
}

// SyncResourceDirs registers the node's shared resource directories, scans their file metadata, and indexes blobs for P2P seeding.
func (s *Seeder) SyncResourceDirs(configs []protocol.NodeResourceDir) []protocol.NodeResourceDir {
	resolved := make([]protocol.NodeResourceDir, 0, len(configs))
	newMap := make(map[string]protocol.NodeResourceDir, len(configs))
	newOrder := make([]string, 0, len(configs))

	for _, d := range configs {
		if strings.TrimSpace(d.ID) == "" || strings.TrimSpace(d.Path) == "" {
			continue
		}
		d.MaxPermission = protocol.NormalizeResourcePerm(d.MaxPermission, protocol.PermReadDownload)
		if d.Category == "" {
			d.Category = "models"
		}
		_ = os.MkdirAll(d.Path, 0o755)
		d.Files, d.FileCount, d.TotalBytes = s.scanSingleDir(d)
		newMap[d.ID] = d
		newOrder = append(newOrder, d.ID)
		resolved = append(resolved, d)
	}

	s.mu.Lock()
	s.dirs = newMap
	s.dirList = newOrder
	s.mu.Unlock()
	return resolved
}

// ResourceDirsSnapshot returns the latest scanned state of all registered resource directories on this node.
func (s *Seeder) ResourceDirsSnapshot() []protocol.NodeResourceDir {
	s.mu.RLock()
	configs := make([]protocol.NodeResourceDir, 0, len(s.dirList))
	for _, id := range s.dirList {
		if d, ok := s.dirs[id]; ok {
			configs = append(configs, d)
		}
	}
	s.mu.RUnlock()
	return s.SyncResourceDirs(configs)
}

func (s *Seeder) scanSingleDir(d protocol.NodeResourceDir) ([]protocol.ResourceFileEntry, int, int64) {
	if !d.Enabled {
		return nil, 0, 0
	}
	entries, err := os.ReadDir(d.Path)
	if err != nil {
		return nil, 0, 0
	}
	var files []protocol.ResourceFileEntry
	var totalBytes int64
	for _, ent := range entries {
		if ent.IsDir() || strings.HasPrefix(ent.Name(), ".") || strings.HasSuffix(ent.Name(), ".part") {
			continue
		}
		info, err := ent.Info()
		if err != nil {
			continue
		}
		fullPath := filepath.Join(d.Path, ent.Name())
		var blobSHA string
		// Index files up to 256 MiB immediately so P2P SHA-256 links are ready
		if info.Size() <= 256*1024*1024 && d.MaxPermission.Allows(protocol.PermUse) {
			if se, err := s.IndexFile(fullPath, d.Category); err == nil {
				blobSHA = se.Manifest.BlobSHA256
			}
		}
		files = append(files, protocol.ResourceFileEntry{
			Name:       ent.Name(),
			SizeBytes:  info.Size(),
			BlobSHA256: blobSHA,
			ModifiedAt: info.ModTime().UTC(),
		})
		totalBytes += info.Size()
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, len(files), totalBytes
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

// ServeHTTP routes /p2p/blobs/{sha256} (HTTP 206 Range) and /p2p/dirs/{dirID}/files (physical MaxPermission ceiling).
func (s *Seeder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, Range")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/p2p/dirs/") {
		s.handleResourceDirHTTP(w, r)
		return
	}
	s.handleBlobRangeHTTP(w, r)
}

func (s *Seeder) handleBlobRangeHTTP(w http.ResponseWriter, r *http.Request) {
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

// handleResourceDirHTTP enforces the node's local MaxPermission ceiling on disk regardless of Manager admin privileges.
func (s *Seeder) handleResourceDirHTTP(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/p2p/dirs/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] != "files" {
		writeP2PErr(w, http.StatusNotFound, errs.CodeNotFound, "invalid node resource directory endpoint", nil)
		return
	}
	dirID := parts[0]

	s.mu.RLock()
	dir, ok := s.dirs[dirID]
	s.mu.RUnlock()
	if !ok || !dir.Enabled {
		writeP2PErr(w, http.StatusNotFound, errs.CodeNotFound, "节点未开启或不存在该共享资源目录: "+dirID, nil)
		return
	}

	rawName := strings.TrimSpace(r.URL.Query().Get("name"))
	safeName, nameErr := sanitizeFileName(rawName)

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if rawName == "" {
			if !dir.MaxPermission.Allows(protocol.PermBrowse) {
				writeCeilingBlocked(w, dir, protocol.PermBrowse, "浏览目录列表")
				return
			}
			files, count, total := s.scanSingleDir(dir)
			dir.Files, dir.FileCount, dir.TotalBytes = files, count, total
			writeP2POK(w, dir)
			return
		}
		if nameErr != nil {
			writeP2PErr(w, http.StatusBadRequest, errs.CodeInvalidArgument, nameErr.Error(), nil)
			return
		}
		if !dir.MaxPermission.Allows(protocol.PermReadDownload) {
			writeCeilingBlocked(w, dir, protocol.PermReadDownload, "下载或读取共享文件")
			return
		}
		target := filepath.Join(dir.Path, safeName)
		st, err := os.Stat(target)
		if err != nil || st.IsDir() {
			writeP2PErr(w, http.StatusNotFound, errs.CodeNotFound, "共享文件不存在: "+safeName, nil)
			return
		}
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename=%q`, safeName))
		http.ServeFile(w, r, target)

	case http.MethodPost, http.MethodPut:
		if nameErr != nil {
			writeP2PErr(w, http.StatusBadRequest, errs.CodeInvalidArgument, nameErr.Error(), nil)
			return
		}
		if !dir.MaxPermission.Allows(protocol.PermReadWrite) {
			writeCeilingBlocked(w, dir, protocol.PermReadWrite, "上传或写入文件")
			return
		}
		target := filepath.Join(dir.Path, safeName)
		if _, err := os.Stat(target); err == nil && !dir.MaxPermission.Allows(protocol.PermFull) {
			writeCeilingBlocked(w, dir, protocol.PermFull, "覆盖已存在文件（当前目录仅允许新增、禁止删改）")
			return
		}
		if err := os.MkdirAll(dir.Path, 0o755); err != nil {
			writeP2PErr(w, http.StatusInternalServerError, errs.CodeInternal, err.Error(), nil)
			return
		}
		tmp := target + ".part"
		out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			writeP2PErr(w, http.StatusInternalServerError, errs.CodeInternal, err.Error(), nil)
			return
		}
		written, copyErr := io.Copy(out, io.LimitReader(r.Body, 2*1024*1024*1024))
		_ = out.Close()
		if copyErr != nil {
			_ = os.Remove(tmp)
			writeP2PErr(w, http.StatusInternalServerError, errs.CodeInternal, copyErr.Error(), nil)
			return
		}
		if err := os.Rename(tmp, target); err != nil {
			_ = os.Remove(tmp)
			writeP2PErr(w, http.StatusInternalServerError, errs.CodeInternal, err.Error(), nil)
			return
		}
		var blobSHA string
		if se, err := s.IndexFile(target, dir.Category); err == nil {
			blobSHA = se.Manifest.BlobSHA256
		}
		writeP2POK(w, protocol.ResourceFileEntry{
			Name:       safeName,
			SizeBytes:  written,
			BlobSHA256: blobSHA,
			ModifiedAt: time.Now().UTC(),
		})

	case http.MethodDelete:
		if nameErr != nil {
			writeP2PErr(w, http.StatusBadRequest, errs.CodeInvalidArgument, nameErr.Error(), nil)
			return
		}
		if !dir.MaxPermission.Allows(protocol.PermFull) {
			writeCeilingBlocked(w, dir, protocol.PermFull, "删除共享目录文件")
			return
		}
		target := filepath.Join(dir.Path, safeName)
		st, err := os.Stat(target)
		if err != nil || st.IsDir() {
			writeP2PErr(w, http.StatusNotFound, errs.CodeNotFound, "待删除文件不存在: "+safeName, nil)
			return
		}
		if err := os.Remove(target); err != nil {
			writeP2PErr(w, http.StatusInternalServerError, errs.CodeInternal, err.Error(), nil)
			return
		}
		writeP2POK(w, map[string]any{"deleted": safeName, "dir_id": dir.ID})

	default:
		writeP2PErr(w, http.StatusMethodNotAllowed, errs.CodeInvalidArgument, "unsupported HTTP method", nil)
	}
}

func sanitizeFileName(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, `/\`) {
		return "", fmt.Errorf("非法文件名 %q", raw)
	}
	base := filepath.Base(trimmed)
	if base == "" || base == "." || base == ".." || strings.HasPrefix(base, ".") {
		return "", fmt.Errorf("非法文件名 %q", raw)
	}
	return base, nil
}

func writeCeilingBlocked(w http.ResponseWriter, dir protocol.NodeResourceDir, need protocol.ResourcePerm, actionDesc string) {
	msg := fmt.Sprintf(
		"算力节点物理目录【%s】已锁定最高权限上限为【%s (%s)】，拒绝执行【%s】（即使 TelaX Manager 管理员亦不可越过节点本地上限）",
		dir.Name, dir.MaxPermission.LabelCN(), dir.MaxPermission, actionDesc,
	)
	writeP2PErr(w, http.StatusForbidden, errs.CodeNodeCeilingBlocked, msg, map[string]any{
		"dir_id":        dir.ID,
		"dir_name":      dir.Name,
		"node_max_perm": dir.MaxPermission,
		"required_perm": need,
	})
}

func writeP2POK(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(errs.Envelope{Code: errs.CodeOK, Msg: "ok", Data: data})
}

func writeP2PErr(w http.ResponseWriter, status int, code errs.Code, msg string, detail map[string]any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errs.Envelope{Code: code, Msg: msg, Detail: detail})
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

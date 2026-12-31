/*
   telax-node
   internal/application/node/agent.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package node coordinates pairing with TelaX Hub, capability reporting, and P2P model synchronization.
package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-proto/errs"
	"github.com/shezw/telax-proto/platform"
	"github.com/shezw/telax-proto/protocol"
)

// Config holds startup settings for a telax-node worker daemon.
type Config struct {
	NodeName       string
	HubBaseURL     string
	P2PPublicURL   string
	ShareDir       string
	SeedingQuotaGB int64
	Capabilities   []string
	GPUs           []protocol.GPUDevice
}

// Agent manages Hub communication and local P2P seeding for one compute device.
type Agent struct {
	cfg         Config
	seeder      *p2p.Seeder
	client      *http.Client
	NodeID      string
	AccessToken string
}

// NewAgent initializes a worker Agent with an attached 16 MiB P2P seeder.
func NewAgent(cfg Config, seeder *p2p.Seeder) *Agent {
	if len(cfg.Capabilities) == 0 {
		cfg.Capabilities = []string{"tela_h3_video", "tela_h3_image"}
	}
	return &Agent{
		cfg:    cfg,
		seeder: seeder,
		client: &http.Client{Timeout: 20 * time.Second},
	}
}

// PairWithPIN exchanges a 6-digit invite PIN with TelaX Hub and registers this node's capabilities.
func (a *Agent) PairWithPIN(ctx context.Context, pin string, certThumbprint string) (protocol.PairExchangeResponse, error) {
	osName, archName := platform.NormalizeGoRuntime(runtime.GOOS, runtime.GOARCH)
	reg := protocol.NodeRegistration{
		Name:           a.cfg.NodeName,
		OS:             osName,
		Arch:           archName,
		P2PEndpoint:    a.cfg.P2PPublicURL,
		SeedingEnabled: a.cfg.ShareDir != "",
		SeedingQuotaGB: a.cfg.SeedingQuotaGB,
		Capabilities:   a.cfg.Capabilities,
		GPUs:           a.cfg.GPUs,
	}
	reqBody := protocol.PairExchangeRequest{
		PIN:            pin,
		Role:           string(platform.RoleNode),
		DeviceName:     a.cfg.NodeName,
		OS:             osName,
		Arch:           archName,
		CertThumbprint: certThumbprint,
		NodeSpec:       &reg,
	}
	var resp protocol.PairExchangeResponse
	if err := a.postJSON(ctx, "/api/v1/pairing/exchange", reqBody, &resp); err != nil {
		return protocol.PairExchangeResponse{}, err
	}
	a.NodeID = resp.DeviceID
	a.AccessToken = resp.AccessToken
	return resp, nil
}

// ScanAndAnnounceShares indexes all regular files in ShareDir and announces their manifests to Hub's P2P tracker.
func (a *Agent) ScanAndAnnounceShares(ctx context.Context) (int, error) {
	if a.cfg.ShareDir == "" {
		return 0, nil
	}
	entries, err := os.ReadDir(a.cfg.ShareDir)
	if err != nil {
		return 0, errs.Wrap(errs.CodeNotFound, "read share directory", err)
	}
	count := 0
	for _, de := range entries {
		if de.IsDir() || strings.HasPrefix(de.Name(), ".") {
			continue
		}
		full := filepath.Join(a.cfg.ShareDir, de.Name())
		se, err := a.seeder.IndexFile(full, "model")
		if err != nil {
			return count, err
		}
		ann := protocol.BlobAnnounceRequest{
			NodeID:      a.NodeID,
			Kind:        se.Kind,
			LogicalName: se.LogicalName,
			P2PEndpoint: a.cfg.P2PPublicURL,
			Manifest:    se.Manifest,
		}
		var ack map[string]any
		if err := a.postJSON(ctx, "/api/v1/p2p/announce", ann, &ack); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

// FetchSharedBlob queries Hub for online peer seeders, pulls 16 MiB chunks concurrently, and becomes a new seeder.
func (a *Agent) FetchSharedBlob(ctx context.Context, sha256Hex, destDir string) (string, error) {
	var loc protocol.BlobLocateResponse
	if err := a.getJSON(ctx, "/api/v1/p2p/locate/"+sha256Hex, &loc); err != nil {
		return "", err
	}
	destPath := filepath.Join(destDir, filepath.Base(loc.LogicalName))
	if err := p2p.PullFromPeers(ctx, loc.Manifest, loc.Peers, destPath, 4); err != nil {
		return "", err
	}
	if a.NodeID != "" && a.cfg.P2PPublicURL != "" {
		if se, err := a.seeder.IndexFile(destPath, loc.Kind); err == nil {
			var ack map[string]any
			_ = a.postJSON(ctx, "/api/v1/p2p/announce", protocol.BlobAnnounceRequest{
				NodeID:      a.NodeID,
				Kind:        se.Kind,
				LogicalName: se.LogicalName,
				P2PEndpoint: a.cfg.P2PPublicURL,
				Manifest:    se.Manifest,
			}, &ack)
		}
	}
	return destPath, nil
}

func (a *Agent) postJSON(ctx context.Context, path string, body any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "marshal request", err)
	}
	url := normalizeHubURL(a.cfg.HubBaseURL) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "build request", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if a.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.AccessToken)
	}
	return a.doEnvelope(req, out)
}

func (a *Agent) getJSON(ctx context.Context, path string, out any) error {
	url := normalizeHubURL(a.cfg.HubBaseURL) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "build request", err)
	}
	if a.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.AccessToken)
	}
	return a.doEnvelope(req, out)
}

func (a *Agent) doEnvelope(req *http.Request, out any) error {
	resp, err := a.client.Do(req)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "hub http call failed", err)
	}
	defer resp.Body.Close()

	var env struct {
		Code      errs.Code       `json:"code"`
		Msg       string          `json:"msg"`
		RequestID string          `json:"request_id"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return errs.Wrap(errs.CodeInternal, fmt.Sprintf("decode hub HTTP %d response", resp.StatusCode), err)
	}
	if env.Code != errs.CodeOK {
		return errs.New(env.Code, env.Msg)
	}
	if out != nil && len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return errs.Wrap(errs.CodeInternal, "decode envelope data", err)
		}
	}
	return nil
}

func normalizeHubURL(raw string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return s
}

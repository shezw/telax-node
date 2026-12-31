/*
   telax-node
   cmd/telax-node/main.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/shezw/telax-node/internal/application/node"
	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-proto/cas"
	"github.com/shezw/telax-proto/pairing"
)

func main() {
	sub := "join"
	args := os.Args[1:]
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}
	if sub != "join" {
		fmt.Fprintf(os.Stderr, "unknown subcommand %q (expected 'join')\n", sub)
		os.Exit(2)
	}

	fs := flag.NewFlagSet("join", flag.ExitOnError)
	pairURL := fs.String("pair-url", "", "Personalized GitHub Pages URL or telax-pair:// URI")
	hubAddr := fs.String("hub", "", "TelaX Hub host:port (if not using --pair-url)")
	pin := fs.String("pin", "", "6-digit pairing PIN (if not using --pair-url)")
	fp := fs.String("fp", "", "Optional Hub TLS thumbprint")
	name := fs.String("name", hostnameOrDefault(), "Display name for this worker node")
	workDir := fs.String("work-dir", "./telax_node_work", "Node working directory for outputs and WebP derivatives")
	p2pListen := fs.String("p2p-addr", "0.0.0.0:8790", "Local P2P Range seeder listen address")
	p2pPublic := fs.String("p2p-url", "", "Advertised LAN P2P base URL (e.g. http://127.0.0.1:8790)")
	shareDir := fs.String("share-dir", "", "Optional directory of models/media shared via LAN P2P")
	quotaGB := fs.Int64("share-quota-gb", 512, "Maximum shared P2P disk quota in GiB")
	caps := fs.String("caps", "tela_h3_video,tela_h3_image,mesh3d_hy3d,moss_tts,video_merge,lmstudio_llm", "Comma-separated capability tags")
	_ = fs.Parse(args)

	targetHub := *hubAddr
	targetPIN := *pin
	targetFP := *fp
	if *pairURL != "" {
		inv, err := pairing.ParseInviteURL(*pairURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid --pair-url: %v\n", err)
			os.Exit(1)
		}
		targetHub = inv.HubEndpoints[0]
		targetPIN = inv.PIN
		targetFP = inv.CertThumbprint
	}
	if targetHub == "" || targetPIN == "" {
		fmt.Fprintln(os.Stderr, "usage: telax-node join --pair-url <URL> OR --hub <HOST:PORT> --pin <6-DIGIT-PIN>")
		os.Exit(2)
	}
	if *p2pPublic == "" {
		_, port, ok := strings.Cut(*p2pListen, ":")
		if !ok || port == "" {
			port = "8790"
		}
		*p2pPublic = "http://127.0.0.1:" + port
	}

	seeder := p2p.NewSeeder(cas.DefaultChunkSize)
	agent := node.NewAgent(node.Config{
		NodeName:       *name,
		WorkDir:        *workDir,
		HubBaseURL:     targetHub,
		P2PPublicURL:   *p2pPublic,
		ShareDir:       *shareDir,
		SeedingQuotaGB: *quotaGB,
		Capabilities:   splitCSV(*caps),
	}, seeder)

	ctx := context.Background()
	res, err := agent.PairWithPIN(ctx, targetPIN, targetFP)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pairing failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Paired with %s as %s\n", res.HubName, res.DeviceID)

	if *shareDir != "" {
		n, err := agent.ScanAndAnnounceShares(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: share scan failed: %v\n", err)
		} else {
			fmt.Printf("Announced %d shared P2P blobs from %s\n", n, *shareDir)
		}
		agent.StartShareWatcher(ctx)
	}
	go agent.RunControlLoop(ctx)

	srv := &http.Server{
		Addr:              *p2pListen,
		Handler:           seeder,
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Printf("TelaX Node P2P Range seeder listening on %s (%s)\n", *p2pListen, *p2pPublic)
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintf(os.Stderr, "p2p seeder stopped: %v\n", err)
		os.Exit(1)
	}
}

func hostnameOrDefault() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "TelaX-Worker"
	}
	return h
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

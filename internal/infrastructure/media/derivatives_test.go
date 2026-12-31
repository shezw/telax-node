/*
   telax-node
   internal/infrastructure/media/derivatives_test.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

package media

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestFFmpegFastStartThumbAnd16FrameScrubStrip(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed on test host")
	}
	tmp := t.TempDir()
	mp4 := filepath.Join(tmp, "shot_001.mp4")
	cmd := exec.Command(
		"ffmpeg", "-y", "-v", "error",
		"-f", "lavfi", "-i", "testsrc=duration=2:size=640x360:rate=24",
		"-c:v", "libx264", "-pix_fmt", "yuv420p",
		"-movflags", "+faststart",
		mp4,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate test mp4 failed: %v %s", err, string(out))
	}

	bundle, err := BuildDerivatives(context.Background(), mp4, filepath.Join(tmp, "derivs"))
	if err != nil {
		t.Fatalf("BuildDerivatives error: %v", err)
	}
	if bundle.Meta.Width != 640 || bundle.Meta.Height != 360 || bundle.Meta.DurationSec < 1.8 {
		t.Fatalf("unexpected probed video meta: %+v", bundle.Meta)
	}
	if bundle.ThumbPath == "" || bundle.ScrubPath == "" || bundle.Meta.ScrubFrames != 16 {
		t.Fatalf("missing WebP thumb or 16-frame scrub strip: %+v", bundle)
	}
	for _, p := range []string{bundle.ThumbPath, bundle.ScrubPath} {
		raw, err := os.ReadFile(p)
		if err != nil || len(raw) < 32 {
			t.Fatalf("missing derivative at %s", p)
		}
		isWebP := string(raw[0:4]) == "RIFF" && string(raw[8:12]) == "WEBP"
		isJPEG := raw[0] == 0xFF && raw[1] == 0xD8
		if !isWebP && !isJPEG {
			t.Fatalf("unexpected image header at %s", p)
		}
	}
}

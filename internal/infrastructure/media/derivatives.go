/*
   telax-node
   internal/infrastructure/media/derivatives.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package media implements L1 ffprobe/GLB metadata extraction, L2 WebP poster + 16-frame scrub strips,
// and L3 -movflags +faststart MP4 remuxing so multi-device asset browsing never requires SMB mounts.
package media

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/shezw/telax-proto/protocol"
)

// DerivativeBundle holds paths to generated L2 preview derivatives alongside L1 probed metadata.
type DerivativeBundle struct {
	Meta      protocol.MediaMeta
	ThumbPath string
	ScrubPath string
}

// ProbeMedia extracts L1 dimensions, duration, frame rate, codec, or GLB mesh counts without loading full payloads.
func ProbeMedia(ctx context.Context, path string) (protocol.MediaMeta, error) {
	st, err := os.Stat(path)
	if err != nil {
		return protocol.MediaMeta{}, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	meta := protocol.MediaMeta{
		Kind:      classifyExt(ext),
		SizeBytes: st.Size(),
	}
	if meta.Kind == "mesh" && ext == ".glb" {
		vCount, fCount := inspectGLBCounts(path)
		meta.VertexCount = vCount
		meta.FaceCount = fCount
		meta.Codec = "glTF-2.0"
		return meta, nil
	}

	if _, err := exec.LookPath("ffprobe"); err != nil {
		return meta, nil
	}
	out, err := exec.CommandContext(
		ctx,
		"ffprobe", "-v", "error",
		"-print_format", "json",
		"-show_format", "-show_streams",
		path,
	).Output()
	if err != nil {
		return meta, nil
	}

	var parsed struct {
		Streams []struct {
			CodecType  string `json:"codec_type"`
			CodecName  string `json:"codec_name"`
			Width      int    `json:"width"`
			Height     int    `json:"height"`
			RFrameRate string `json:"r_frame_rate"`
			Duration   string `json:"duration"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if json.Unmarshal(out, &parsed) != nil {
		return meta, nil
	}
	if d, err := strconv.ParseFloat(parsed.Format.Duration, 64); err == nil && d > 0 {
		meta.DurationSec = d
	}
	for _, s := range parsed.Streams {
		switch s.CodecType {
		case "video":
			if meta.Width == 0 {
				meta.Width = s.Width
				meta.Height = s.Height
				meta.Codec = s.CodecName
				meta.FPS = parseRatioFPS(s.RFrameRate)
				if meta.DurationSec == 0 {
					if d, err := strconv.ParseFloat(s.Duration, 64); err == nil {
						meta.DurationSec = d
					}
				}
			}
		case "audio":
			meta.HasAudio = true
			if meta.Kind == "audio" && meta.Codec == "" {
				meta.Codec = s.CodecName
			}
		}
	}
	return meta, nil
}

// BuildDerivatives generates L2 thumb_360.webp and (for videos) scrub_16f.webp 16-frame hover-scrub sprite strips.
func BuildDerivatives(ctx context.Context, srcPath, outDir string) (DerivativeBundle, error) {
	meta, err := ProbeMedia(ctx, srcPath)
	if err != nil {
		return DerivativeBundle{}, err
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		return DerivativeBundle{Meta: meta}, nil
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return DerivativeBundle{Meta: meta}, err
	}

	base := strings.TrimSuffix(filepath.Base(srcPath), filepath.Ext(srcPath))
	bundle := DerivativeBundle{Meta: meta}

	switch meta.Kind {
	case "video":
		bundle.ThumbPath = encodeScaledImage(ctx, srcPath, filepath.Join(outDir, base+"_thumb_360"), "scale=360:-2")

		// Extract 16 evenly spaced frames across video duration into a 16x1 horizontal hover-scrub sprite strip.
		const frames = 16
		fpsExpr := "8"
		if meta.DurationSec > 0.25 {
			fpsExpr = fmt.Sprintf("%.4f", float64(frames)/meta.DurationSec)
		}
		vf := fmt.Sprintf("fps=%s,scale=-2:140,tile=%dx1", fpsExpr, frames)
		bundle.ScrubPath = encodeScaledImage(ctx, srcPath, filepath.Join(outDir, base+"_scrub_16f"), vf)
		if bundle.ScrubPath != "" {
			bundle.Meta.ScrubFrames = frames
		}
	case "image":
		bundle.ThumbPath = encodeScaledImage(ctx, srcPath, filepath.Join(outDir, base+"_thumb_360"), "scale=360:-2")
	}
	return bundle, nil
}

// encodeScaledImage prefers libwebp when compiled into ffmpeg and falls back seamlessly to mjpeg (-q:v 4).
func encodeScaledImage(ctx context.Context, srcPath, outStem, vf string) string {
	webpOut := outStem + ".webp"
	if exec.CommandContext(
		ctx, "ffmpeg", "-y", "-v", "error",
		"-i", srcPath, "-frames:v", "1",
		"-vf", vf,
		"-c:v", "libwebp", "-quality", "76",
		webpOut,
	).Run() == nil {
		if st, err := os.Stat(webpOut); err == nil && st.Size() > 0 {
			return webpOut
		}
	}
	_ = os.Remove(webpOut)

	jpgOut := outStem + ".jpg"
	if exec.CommandContext(
		ctx, "ffmpeg", "-y", "-v", "error",
		"-i", srcPath, "-frames:v", "1",
		"-vf", vf,
		"-q:v", "4",
		jpgOut,
	).Run() == nil {
		if st, err := os.Stat(jpgOut); err == nil && st.Size() > 0 {
			return jpgOut
		}
	}
	_ = os.Remove(jpgOut)
	return ""
}

func classifyExt(ext string) string {
	switch ext {
	case ".mp4", ".mov", ".mkv", ".webm", ".avi":
		return "video"
	case ".png", ".jpg", ".jpeg", ".webp", ".bmp":
		return "image"
	case ".glb", ".gltf", ".obj", ".fbx":
		return "mesh"
	case ".wav", ".mp3", ".flac", ".m4a", ".ogg":
		return "audio"
	default:
		return "blob"
	}
}

func parseRatioFPS(raw string) float64 {
	parts := strings.SplitN(raw, "/", 2)
	if len(parts) != 2 {
		v, _ := strconv.ParseFloat(raw, 64)
		return v
	}
	num, _ := strconv.ParseFloat(parts[0], 64)
	den, _ := strconv.ParseFloat(parts[1], 64)
	if den <= 0 {
		return 0
	}
	return float64(int((num/den)*100+0.5)) / 100.0
}

// inspectGLBCounts parses binary glTF 2.0 header and JSON chunk 0 to count accessor vertices/indices.
func inspectGLBCounts(path string) (vertices int, faces int) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0
	}
	defer f.Close()
	var hdr [20]byte
	if _, err := f.Read(hdr[:]); err != nil {
		return 0, 0
	}
	if binary.LittleEndian.Uint32(hdr[0:4]) != 0x46546C67 { // "glTF"
		return 0, 0
	}
	chunkLen := binary.LittleEndian.Uint32(hdr[12:16])
	chunkType := binary.LittleEndian.Uint32(hdr[16:20])
	if chunkType != 0x4E4F534A || chunkLen == 0 || chunkLen > 8*1024*1024 { // "JSON"
		return 0, 0
	}
	buf := make([]byte, int(chunkLen))
	if _, err := f.Read(buf); err != nil {
		return 0, 0
	}
	var doc struct {
		Accessors []struct {
			Count int `json:"count"`
		} `json:"accessors"`
		Meshes []struct {
			Primitives []struct {
				Attributes map[string]int `json:"attributes"`
				Indices    *int           `json:"indices"`
			} `json:"primitives"`
		} `json:"meshes"`
	}
	if json.Unmarshal(buf, &doc) != nil {
		return 0, 0
	}
	for _, m := range doc.Meshes {
		for _, p := range m.Primitives {
			if posIdx, ok := p.Attributes["POSITION"]; ok && posIdx >= 0 && posIdx < len(doc.Accessors) {
				vertices += doc.Accessors[posIdx].Count
			}
			if p.Indices != nil && *p.Indices >= 0 && *p.Indices < len(doc.Accessors) {
				faces += doc.Accessors[*p.Indices].Count / 3
			}
		}
	}
	return vertices, faces
}

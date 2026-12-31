/*
   telax-node
   internal/infrastructure/packs/runner_test.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

package packs_test

import (
	"context"
	"testing"

	"github.com/shezw/telax-node/internal/infrastructure/media"
	"github.com/shezw/telax-node/internal/infrastructure/packs"
	"github.com/shezw/telax-proto/protocol"
)

func TestExecuteMesh3DAndProbeGLBCounts(t *testing.T) {
	tmp := t.TempDir()
	r := packs.NewRunner(tmp, "")
	res, err := r.Execute(context.Background(), protocol.JobRecord{
		JobID:          "job_mesh_1",
		Scene:          "mesh_3d",
		ParametersJSON: map[string]any{"mesh_preset": "char_6k"},
	}, nil)
	if err != nil {
		t.Fatalf("Execute mesh_3d failed: %v", err)
	}
	meta, err := media.ProbeMedia(context.Background(), res.OutputPath)
	if err != nil {
		t.Fatalf("ProbeMedia(.glb) failed: %v", err)
	}
	if meta.Kind != "mesh" || meta.VertexCount != 8 || meta.FaceCount != 12 {
		t.Fatalf("unexpected GLB metadata: %+v", meta)
	}
}

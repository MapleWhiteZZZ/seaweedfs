package launcher

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestG15d_ManifestWriter_WritesDeterministicFiles(t *testing.T) {
	dir := t.TempDir()
	manifests := []RenderedManifest{{
		Name: "sw-blockvolume-pvc-a-r1",
		YAML: []byte("kind: Deployment\nmetadata:\n  name: sw-blockvolume-pvc-a-r1\n"),
	}}
	if err := WriteRenderedManifests(dir, manifests); err != nil {
		t.Fatalf("WriteRenderedManifests: %v", err)
	}
	path := filepath.Join(dir, "sw-blockvolume-pvc-a-r1.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if string(raw) != string(manifests[0].YAML) {
		t.Fatalf("raw=%q want %q", raw, manifests[0].YAML)
	}
	if err := WriteRenderedManifests(dir, manifests); err != nil {
		t.Fatalf("second WriteRenderedManifests: %v", err)
	}
}

func TestG15e_ManifestWriter_SyncRemovesStaleRenderedFiles(t *testing.T) {
	dir := t.TempDir()
	if err := WriteRenderedManifests(dir, []RenderedManifest{
		{Name: "sw-blockvolume-old-r1", YAML: []byte("old\n")},
		{Name: "sw-blockvolume-keep-r1", YAML: []byte("old keep\n")},
	}); err != nil {
		t.Fatalf("seed manifests: %v", err)
	}
	if err := SyncRenderedManifests(dir, []RenderedManifest{
		{Name: "sw-blockvolume-keep-r1", YAML: []byte("new keep\n")},
	}, nil); err != nil {
		t.Fatalf("SyncRenderedManifests: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sw-blockvolume-old-r1.yaml")); !os.IsNotExist(err) {
		t.Fatalf("stale manifest still exists or stat err=%v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "sw-blockvolume-keep-r1.yaml"))
	if err != nil {
		t.Fatalf("read kept manifest: %v", err)
	}
	if string(raw) != "new keep\n" {
		t.Fatalf("kept manifest=%q", raw)
	}
}

// A volume that manifests could not be made for keeps its files. It keeps none of
// another volume: not that of a deleted one, nor that of a replica that is gone.
func TestSyncKeepsTheFilesOfAVolumeWithoutManifests(t *testing.T) {
	dir := t.TempDir()
	manifest := func(volume, replica string) RenderedManifest {
		name := workloadName(volume, replica)
		return RenderedManifest{Name: name, YAML: []byte("kind: Deployment\nmetadata:\n  labels:\n    " + LabelVolume + ": " + volume + "\n")}
	}
	if err := WriteRenderedManifests(dir, []RenderedManifest{
		manifest("pvc-a", "r1"), manifest("pvc-b", "r1"), manifest("pvc-b", "r2"), manifest("pvc-old", "r1"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := SyncRenderedManifests(dir, []RenderedManifest{manifest("pvc-b", "r2")}, map[string]error{"pvc-a": errors.New("no plan")}); err != nil {
		t.Fatal(err)
	}
	var left []string
	entries, err := os.ReadDir(dir)
	for _, entry := range entries {
		left = append(left, entry.Name())
	}
	if want := []string{"sw-blockvolume-pvc-a-r1.yaml", "sw-blockvolume-pvc-b-r2.yaml"}; err != nil || !slices.Equal(left, want) {
		t.Fatalf("files %v (%v), want %v", left, err, want)
	}
}

func TestG15d_ManifestWriter_RequiresDir(t *testing.T) {
	if err := WriteRenderedManifests("", nil); err == nil {
		t.Fatal("expected error")
	}
}

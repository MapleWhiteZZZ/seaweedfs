package launcher

import (
	"fmt"
	"os"
	"path/filepath"
)

// WriteRenderedManifests writes rendered manifests idempotently. It is a
// filesystem seam for QA/harness consumption; applying to Kubernetes remains a
// separate operator action in this slice.
func WriteRenderedManifests(dir string, manifests []RenderedManifest) error {
	if dir == "" {
		return fmt.Errorf("launcher: manifest dir is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("launcher: mkdir %q: %w", dir, err)
	}
	for _, manifest := range manifests {
		if manifest.Name == "" {
			return fmt.Errorf("launcher: manifest missing name")
		}
		path := filepath.Join(dir, manifest.Name+".yaml")
		tmp, err := os.CreateTemp(dir, manifest.Name+".*.tmp")
		if err != nil {
			return fmt.Errorf("launcher: temp %s: %w", manifest.Name, err)
		}
		tmpName := tmp.Name()
		if _, err := tmp.Write(manifest.YAML); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return fmt.Errorf("launcher: write temp %s: %w", manifest.Name, err)
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmpName)
			return fmt.Errorf("launcher: close temp %s: %w", manifest.Name, err)
		}
		if err := os.Rename(tmpName, path); err != nil {
			_ = os.Remove(tmpName)
			return fmt.Errorf("launcher: rename %s: %w", manifest.Name, err)
		}
	}
	return nil
}

// SyncRenderedManifests makes dir contain exactly the rendered manifest set
// managed by this launcher. It writes desired manifests first, then removes
// stale *.yaml files, so a transient write failure does not erase the last
// usable desired state. The files of the volumes in missing, which manifests
// could not be made for, are not stale.
func SyncRenderedManifests(dir string, manifests []RenderedManifest, missing map[string]error) error {
	if err := WriteRenderedManifests(dir, manifests); err != nil {
		return err
	}
	desired := make(map[string]bool, len(manifests))
	for _, manifest := range manifests {
		desired[manifest.Name+".yaml"] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("launcher: readdir %q: %w", dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" || desired[entry.Name()] {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if len(missing) > 0 {
			raw, err := os.ReadFile(path)
			if err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("launcher: read manifest %s: %w", entry.Name(), err)
			}
			// What is not a manifest names no volume, and goes as before.
			identity, _ := DecodeRenderedDeploymentIdentity(RenderedManifest{Name: entry.Name(), YAML: raw})
			if _, ok := missing[identity.Labels[LabelVolume]]; ok {
				continue
			}
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("launcher: remove stale manifest %s: %w", entry.Name(), err)
		}
	}
	return nil
}

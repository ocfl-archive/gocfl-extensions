package ext_NNNN_thumbnail

import (
	"os"
	"path/filepath"
	"testing"
)

func TestThumbnailAutoconfig(t *testing.T) {
	conf := &ConfigThumbnail{}
	mini, err := Autoconfig(conf, map[string]string{}, nil)
	if err != nil {
		t.Fatalf("Autoconfig failed: %v", err)
	}
	if mini == nil {
		t.Fatalf("expected non-nil miniConfig")
	}
}

func TestThumbnailInitConfig(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "thumb_init_test_*")
	if err != nil {
		t.Fatalf("cannot create temp dir: %v", err)
	}
	defer func(path string) {
		err := os.RemoveAll(path)
		if err != nil {

		}
	}(tmpDir)

	conf := &ConfigThumbnail{}
	scriptFolder := filepath.Join(tmpDir, "scripts")
	newConf, mini, err := InitConfig(conf, scriptFolder, nil)
	if err != nil {
		t.Fatalf("InitConfig failed: %v", err)
	}
	if newConf == nil {
		t.Fatalf("expected non-nil newConf")
	}
	if mini == nil {
		t.Fatalf("expected non-nil mini")
	}
}

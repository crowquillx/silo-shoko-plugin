package config

import (
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

// decodeWith decodes a working connection with the settings in extra added or
// replaced.
func decodeWith(t *testing.T, extra map[string]any) (Connection, error) {
	t.Helper()
	raw := map[string]any{
		"base_url":           "http://shoko:8111",
		"api_key":            "secret",
		"vfs_root":           "/srv/silo/shoko-vfs",
		"managed_folder_map": `{"1":"/media/anime"}`,
	}
	for key, value := range extra {
		raw[key] = value
	}
	value, err := structpb.NewStruct(raw)
	if err != nil {
		t.Fatal(err)
	}
	return Decode([]*pluginv1.ConfigEntry{{Key: connectionKey, Value: value}})
}

func TestDecodeConnection(t *testing.T) {
	cfg, err := decodeWith(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ManagedFolderMap[1] != "/media/anime" {
		t.Fatalf("managed folder map = %#v", cfg.ManagedFolderMap)
	}
}

func TestDecodeRejectsOverlappingRoots(t *testing.T) {
	if _, err := decodeWith(t, map[string]any{"vfs_root": "/media/anime/vfs"}); err == nil {
		t.Fatal("overlapping roots were accepted")
	}
}

func TestDecodePublicImageURL(t *testing.T) {
	decode := func(imageURL string) (Connection, error) {
		return decodeWith(t, map[string]any{"image_mode": "public_url", "image_base_url": imageURL})
	}

	if _, err := decode(""); err == nil {
		t.Fatal("the public URL mode was accepted without a URL")
	}
	cfg, err := decode(" https://shoko-images.example.com ")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ImageURLBase() != "https://shoko-images.example.com" {
		t.Fatalf("images use %q", cfg.ImageURLBase())
	}
	for _, bad := range []string{"shoko-images.example.com", "ftp://shoko", "https://user:pass@shoko", "https://shoko?x=1"} {
		if _, err := decode(bad); err == nil {
			t.Fatalf("image_base_url %q was accepted", bad)
		}
	}
}

func TestDecodeImageModes(t *testing.T) {
	cfg, err := decodeWith(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ImageMode != ImageDirect || cfg.ImageURLBase() != "http://shoko:8111" {
		t.Fatalf("default mode = %q, images use %q", cfg.ImageMode, cfg.ImageURLBase())
	}
	s3 := map[string]any{
		"image_mode":           "s3",
		"s3_endpoint":          "https://s3.example.com",
		"s3_region":            "garage",
		"s3_bucket":            "shoko-images",
		"s3_access_key_id":     "key",
		"s3_secret_access_key": "secret",
	}
	cfg, err = decodeWith(t, s3)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ImageMode != ImageS3 || cfg.ImageS3.Bucket != "shoko-images" || cfg.ImageS3.Region != "garage" {
		t.Fatalf("S3 config = %#v", cfg.ImageS3)
	}
	for name, change := range map[string]map[string]any{
		"missing bucket":  {"s3_bucket": ""},
		"missing secret":  {"s3_secret_access_key": ""},
		"endpoint path":   {"s3_endpoint": "https://s3.example.com/shoko-images"},
		"endpoint scheme": {"s3_endpoint": "s3.example.com"},
		"unknown mode":    {"image_mode": "ftp"},
	} {
		broken := map[string]any{}
		for key, value := range s3 {
			broken[key] = value
		}
		for key, value := range change {
			broken[key] = value
		}
		if _, err := decodeWith(t, broken); err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}
}

func TestDecodeLiveUpdatesAndSiloRefresh(t *testing.T) {
	cfg, err := decodeWith(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.LiveUpdates || cfg.SiloBaseURL != "" || cfg.SiloAPIKey != "" || cfg.IntroDBAPIKey != "" || cfg.ShortSeasonTitles || !cfg.Animap {
		t.Fatalf("defaults = %#v", cfg)
	}
	cfg, err = decodeWith(t, map[string]any{"live_updates": false, "silo_base_url": "http://silo:8080/", "silo_api_key": "sa_key", "introdb_api_key": " tidb_key ", "short_season_titles": true, "animap": false})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LiveUpdates || cfg.SiloBaseURL != "http://silo:8080" || cfg.SiloAPIKey != "sa_key" || cfg.IntroDBAPIKey != "tidb_key" || !cfg.ShortSeasonTitles || cfg.Animap {
		t.Fatalf("decoded = %#v", cfg)
	}
	for _, extra := range []map[string]any{
		{"silo_base_url": "http://silo:8080"},
		{"silo_api_key": "sa_key"},
		{"silo_base_url": "silo:8080", "silo_api_key": "sa_key"},
	} {
		if _, err := decodeWith(t, extra); err == nil {
			t.Fatalf("accepted %v", extra)
		}
	}
}

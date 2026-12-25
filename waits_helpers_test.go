package main

import (
	"context"
	"path/filepath"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
)

func huntSource(updates *liveUpdates) string {
	return filepath.Join(filepath.Dir(updates.reconciler.Root()), "source")
}

func pollOnce(t *testing.T, scans *scanSourceServer, marker string) int {
	t.Helper()
	response, err := scans.PollChanges(context.Background(), &pluginv1.PollChangesRequest{Marker: marker})
	if err != nil {
		t.Fatal(err)
	}
	return len(response.GetSourcePaths())
}

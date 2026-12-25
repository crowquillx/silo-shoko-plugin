package reconcile

import (
	"context"
	"strings"
	"testing"
)

// Whatever Shoko or a proxy answers for the lists of all series, groups or
// episodes, or for the lookups by ID that fill their gaps, the crawl never
// takes it for shows being gone.
func TestCrawlFromListsWithRefusalsKeepsTheVFS(t *testing.T) {
	isAll := func(path string) bool {
		return path == "/Group" || path == "/Series" || path == "/Series/AniDB" || path == "/Episode"
	}
	for name, refusal := range refusals {
		for _, tt := range []struct {
			name    string
			refused func(path string) bool
			works   bool
		}{
			{"lists", isAll, true},
			{"group list", func(path string) bool { return path == "/Group" }, true},
			{"episode list", func(path string) bool { return path == "/Episode" }, true},
			{"IDs", func(path string) bool { return !isList(path) && !isAll(path) }, false},
			{"IDs and the episode list", func(path string) bool { return !isList(path) && (path == "/Episode" || !isAll(path)) }, false},
		} {
			for _, lists := range []int{5, 6} {
				t.Run(strings.Join([]string{name, tt.name}, " "), func(t *testing.T) {
					fake := listedLibrary(lists)
					engine, root := crawled(t, fake)
					links := vfsLinks(t, root)
					fake.update(func() {
						fake.refuse = func(path string) (int, string) {
							if tt.refused(path) {
								return refusal.status, refusal.body
							}
							return 0, ""
						}
					})
					outcome, err := engine.Step(context.Background(), 0)
					if tt.works && (err != nil || !outcome.Complete) {
						t.Fatalf("complete = %v, %v", outcome.Complete, err)
					}
					got := vfsLinks(t, root)
					// When Shoko itself says that the one group read by ID is
					// gone, its few series get folders of their own.
					moved := strings.HasSuffix(name, "Shoko's") && tt.name == "IDs"
					if len(got) != len(links) || !moved && strings.Join(got, "\n") != strings.Join(links, "\n") {
						t.Fatalf("%d links are left of %d, or they moved (%v)", len(got), len(links), err)
					}
				})
			}
		}
	}
}

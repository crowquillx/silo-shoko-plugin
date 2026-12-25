package shoko

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// distinct sets every field below value to a value of its own.
func distinct(value reflect.Value, next *int) {
	*next++
	switch value.Interface().(type) {
	case time.Time:
		value.Set(reflect.ValueOf(time.Unix(1_600_000_000+int64(*next), 0).UTC()))
		return
	case json.RawMessage:
		value.Set(reflect.ValueOf(json.RawMessage("{}")))
		return
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int64:
		value.SetInt(int64(*next))
	case reflect.Float64:
		value.SetFloat(float64(*next))
	case reflect.Bool:
		value.SetBool(true)
	case reflect.String:
		value.SetString(fmt.Sprint("text ", *next))
	case reflect.Pointer:
		value.Set(reflect.New(value.Type().Elem()))
		distinct(value.Elem(), next)
	case reflect.Slice:
		value.Set(reflect.MakeSlice(value.Type(), 2, 2))
		distinct(value.Index(0), next)
		distinct(value.Index(1), next)
	case reflect.Struct:
		for i := range value.NumField() {
			distinct(value.Field(i), next)
		}
	default:
		panic("distinct: " + value.Type().String())
	}
}

// requireStored fails unless every field of stored is set and has the value the
// field of the same name has in whole.
func requireStored(t *testing.T, path string, stored, whole reflect.Value) {
	t.Helper()
	if stored.Kind() == reflect.Pointer {
		stored, whole = stored.Elem(), whole.Elem()
	}
	if stored.Type() == whole.Type() && stored.Kind() != reflect.Slice {
		if stored.IsZero() || !reflect.DeepEqual(stored.Interface(), whole.Interface()) {
			t.Errorf("%s = %v, want %v", path, stored, whole)
		}
		return
	}
	switch stored.Kind() {
	case reflect.Slice:
		if stored.Len() == 0 || stored.Len() != whole.Len() {
			t.Errorf("%s has %d entries, want %d", path, stored.Len(), whole.Len())
			return
		}
		for i := range stored.Len() {
			requireStored(t, fmt.Sprintf("%s[%d]", path, i), stored.Index(i), whole.Index(i))
		}
	case reflect.Struct:
		for i := range stored.NumField() {
			field := stored.Type().Field(i)
			name := field.Name
			if name == "MainTitles" {
				name = "Titles"
			}
			requireStored(t, path+"."+field.Name, stored.Field(i), whole.FieldByName(name))
		}
	default:
		t.Errorf("%s is a %s, want a %s", path, stored.Type(), whole.Type())
	}
}

// Stored sets every field the stored types have, so a reader can rely on each
// field it can name.
func TestStoredSetsEveryField(t *testing.T) {
	next := 0
	var file File
	var series Series
	var group Group
	var episode Episode
	for _, value := range []any{&file, &series, &group, &episode} {
		distinct(reflect.ValueOf(value).Elem(), &next)
	}
	series.AniDB.Titles[0].Type, series.AniDB.Titles[1].Type = "Main", "main"
	requireStored(t, "File", reflect.ValueOf(file.Stored()), reflect.ValueOf(file))
	requireStored(t, "Series", reflect.ValueOf(series.Stored()), reflect.ValueOf(series))
	requireStored(t, "Group", reflect.ValueOf(group.Stored()), reflect.ValueOf(group))
	requireStored(t, "Episode", reflect.ValueOf(episode.Stored()), reflect.ValueOf(episode))

	series.AniDB.Titles[0].Type = "Official"
	if got := series.Stored().AniDB.MainTitles; len(got) != 1 || got[0] != series.AniDB.Titles[1] {
		t.Errorf("MainTitles = %v, want only %v", got, series.AniDB.Titles[1])
	}
}

// storedFormat is what version 3 of the crawl state holds of each entry.
//
// If this test fails because a field was added to a stored type, raise
// stateVersion in internal/reconcile and update this list: the files of earlier
// versions lack the field, and would be read as if Shoko had left it empty.
const storedFormat = `
file.id file.size file.isVariation file.isIgnored
file.locations.id file.locations.managedFolderId file.locations.relativePath file.locations.isAccessible
file.locations.primaryId file.locations.isPreferredGroup file.locations.isSymbolicLink
file.seriesIds.seriesId.id file.seriesIds.seriesId.aniDB
file.seriesIds.seriesId.tmdb.episode file.seriesIds.seriesId.tmdb.movie file.seriesIds.seriesId.tmdb.show
file.seriesIds.episodeIds.id file.seriesIds.episodeIds.aniDB
file.seriesIds.episodeIds.tmdb.episode file.seriesIds.episodeIds.tmdb.movie file.seriesIds.episodeIds.tmdb.show
file.metadataCrossReferences.ids file.updated
series.ids.id series.ids.parentSeries series.ids.parentGroup series.ids.topLevelGroup series.ids.aniDB
series.ids.tvDB series.ids.imDB series.ids.tmdb.episode series.ids.tmdb.movie series.ids.tmdb.show
series.name series.description series.aniDB.type series.aniDB.airDate series.aniDB.title
series.aniDB.titles.name series.aniDB.titles.language series.aniDB.titles.type
series.aniDB.titles.default series.aniDB.titles.preferred
IMAGES(series.images.posters) IMAGES(series.images.backdrops)
group.ids.id group.ids.preferredSeries group.ids.mainSeries group.ids.mainAnime
group.ids.parentGroup group.ids.topLevelGroup group.name
episode.ids.id episode.ids.parentSeries episode.ids.parentGroup episode.ids.topLevelGroup episode.ids.aniDB
episode.ids.tvDB episode.ids.imDB episode.ids.tmdb.episode episode.ids.tmdb.movie episode.ids.tmdb.show
episode.aniDB.id episode.aniDB.animeId episode.aniDB.type episode.aniDB.episodeNumber
`

func TestStoredFormatOnlyChangesWithTheStateVersion(t *testing.T) {
	var want []string
	for _, field := range strings.Fields(storedFormat) {
		if prefix, ok := strings.CutPrefix(field, "IMAGES("); ok {
			for _, name := range strings.Fields("id uid type source resourceID contentType available disabled preferred desired languageCode width height") {
				want = append(want, strings.TrimSuffix(prefix, ")")+"."+name)
			}
			continue
		}
		want = append(want, field)
	}
	var got []string
	var walk func(path string, kind reflect.Type)
	walk = func(path string, kind reflect.Type) {
		for kind.Kind() == reflect.Pointer || kind.Kind() == reflect.Slice {
			kind = kind.Elem()
		}
		if kind.Kind() != reflect.Struct || kind == reflect.TypeFor[time.Time]() {
			got = append(got, path)
			return
		}
		for i := range kind.NumField() {
			name, _, _ := strings.Cut(kind.Field(i).Tag.Get("json"), ",")
			walk(path+"."+name, kind.Field(i).Type)
		}
	}
	walk("file", reflect.TypeFor[StoredFile]())
	walk("series", reflect.TypeFor[StoredSeries]())
	walk("group", reflect.TypeFor[StoredGroup]())
	walk("episode", reflect.TypeFor[StoredEpisode]())
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the stored fields changed; see storedFormat\n got %v\nwant %v", got, want)
	}
}

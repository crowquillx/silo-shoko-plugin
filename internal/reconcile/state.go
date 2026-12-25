package reconcile

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

const stateVersion = 3

// stateTempPrefix starts the name of a state file that is still being written.
const stateTempPrefix = ".shokoanime-crawl-state-"

var errStaleState = errors.New("reconcile: stale crawl state")

type phase string

const (
	phaseFolders  phase = "folders"
	phaseFiles    phase = "files"
	phaseSeries   phase = "series"
	phaseGroups   phase = "groups"
	phaseEpisodes phase = "episodes"
	phaseReady    phase = "ready"
)

// crawlState is deliberately self-contained. If the plugin process is
// stopped between any two API calls, the next invocation can resume without
// asking Shoko to repeat pages that were already committed here.
type crawlState struct {
	Version        int                         `json:"version"`
	Fingerprint    string                      `json:"fingerprint"`
	Phase          phase                       `json:"phase"`
	FolderIDs      []int                       `json:"folder_ids"`
	FolderIndex    int                         `json:"folder_index"`
	ManagedFolders map[int]shoko.ManagedFolder `json:"managed_folders"`
	NextFilePage   map[int]int                 `json:"next_file_page"`
	// FolderFiles counts the files read from each folder so far.
	FolderFiles map[int]int                 `json:"folder_files,omitempty"`
	Files       []shoko.StoredFile          `json:"files"`
	SeriesIDs   []int                       `json:"series_ids"`
	SeriesDone  map[int]bool                `json:"series_done"`
	Series      map[int]shoko.StoredSeries  `json:"series"`
	GroupIDs    []int                       `json:"group_ids"`
	GroupDone   map[int]bool                `json:"group_done"`
	Groups      map[int]shoko.StoredGroup   `json:"groups"`
	GroupSeries map[int][]int               `json:"group_series"`
	EpisodeIDs  []int                       `json:"episode_ids"`
	EpisodeDone map[int]bool                `json:"episode_done"`
	Episodes    map[int]shoko.StoredEpisode `json:"episodes"`
	UpdatedAt   time.Time                   `json:"updated_at"`
}

// fileStamp identifies one written version of a state file.
type fileStamp struct {
	modified int64
	size     int64
}

func stampOf(info os.FileInfo) fileStamp {
	return fileStamp{modified: info.ModTime().UnixNano(), size: info.Size()}
}

// stampFile returns the stamp of the file at path, and false if there is none.
func stampFile(path string) (fileStamp, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return fileStamp{}, false
	}
	return stampOf(info), true
}

func loadState(path string) (*crawlState, error) {
	state, _, err := loadStampedState(path)
	return state, err
}

// loadStampedState is loadState with the file's stamp from before it was read.
func loadStampedState(path string) (*crawlState, fileStamp, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, fileStamp{}, nil
	}
	if err != nil {
		return nil, fileStamp{}, fmt.Errorf("reconcile: inspect crawl state: %w", err)
	}
	state, err := readState(path, info)
	return state, stampOf(info), err
}

func readState(path string, info os.FileInfo) (*crawlState, error) {
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("reconcile: crawl state is not a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("reconcile: open crawl state: %w", err)
	}
	defer file.Close()
	state, err := decodeState(file)
	if err != nil {
		return nil, fmt.Errorf("reconcile: decode crawl state: %w", err)
	}
	if state.Version != stateVersion {
		return nil, fmt.Errorf("%w: version %d", errStaleState, state.Version)
	}
	if state.ManagedFolders == nil {
		state.ManagedFolders = make(map[int]shoko.ManagedFolder)
	}
	if state.NextFilePage == nil {
		state.NextFilePage = make(map[int]int)
	}
	if state.SeriesDone == nil {
		state.SeriesDone = make(map[int]bool)
	}
	if state.Series == nil {
		state.Series = make(map[int]shoko.StoredSeries)
	}
	if state.GroupDone == nil {
		state.GroupDone = make(map[int]bool)
	}
	if state.Groups == nil {
		state.Groups = make(map[int]shoko.StoredGroup)
	}
	if state.GroupSeries == nil {
		state.GroupSeries = make(map[int][]int)
	}
	if state.EpisodeDone == nil {
		state.EpisodeDone = make(map[int]bool)
	}
	if state.Episodes == nil {
		state.Episodes = make(map[int]shoko.StoredEpisode)
	}
	return state, nil
}

// decodeState reads a crawl state one entry at a time. So reading takes about
// the memory the state itself does, whatever the size of the file, and there is
// no size saveState can write that cannot be read back. Versions up to 0.9.2
// stored every entry whole, in files several times the size, and refused to
// read more than 256 MiB of them.
func decodeState(reader io.Reader) (*crawlState, error) {
	decoder := json.NewDecoder(bufio.NewReaderSize(reader, 1<<20))
	state := &crawlState{}
	err := decodeObject(decoder, func(key string) error {
		switch key {
		case "files":
			return decodeFiles(decoder, state)
		case "series":
			return decodeEntries(decoder, &state.Series)
		case "groups":
			return decodeEntries(decoder, &state.Groups)
		case "episodes":
			return decodeEntries(decoder, &state.Episodes)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		field, err := json.Marshal(map[string]json.RawMessage{key: value})
		if err != nil {
			return err
		}
		return json.Unmarshal(field, state)
	})
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("data after the state")
	}
	return state, nil
}

// decodeObject calls value for each key of the JSON object that comes next, to
// decode the key's value. It accepts null as an empty object.
func decodeObject(decoder *json.Decoder, value func(key string) error) error {
	return decodeUntil(decoder, '{', func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		return value(token.(string)) // an object's keys are always strings
	})
}

func decodeEntries[T any](decoder *json.Decoder, entries *map[int]T) error {
	*entries = make(map[int]T)
	return decodeObject(decoder, func(key string) error {
		id, err := strconv.Atoi(key)
		if err != nil {
			return err
		}
		var entry T
		if err := decoder.Decode(&entry); err != nil {
			return err
		}
		(*entries)[id] = entry
		return nil
	})
}

func decodeFiles(decoder *json.Decoder, state *crawlState) error {
	return decodeUntil(decoder, '[', func() error {
		var file shoko.StoredFile
		if err := decoder.Decode(&file); err != nil {
			return err
		}
		state.Files = append(state.Files, file)
		return nil
	})
}

// decodeUntil calls next until the JSON object or list that opens with open
// ends.
func decodeUntil(decoder *json.Decoder, open json.Delim, next func() error) error {
	token, err := decoder.Token()
	if err != nil || token == nil {
		return err
	}
	if token != open {
		return fmt.Errorf("found %v, want %v", token, open)
	}
	for decoder.More() {
		if err := next(); err != nil {
			return err
		}
	}
	_, err = decoder.Token()
	return err
}

func saveState(path string, state *crawlState) error {
	if state == nil {
		return errors.New("reconcile: crawl state is nil")
	}
	state.Version = stateVersion
	state.UpdatedAt = time.Now().UTC()
	directory := filepath.Dir(path)
	tmpFile, err := os.CreateTemp(directory, stateTempPrefix+"*")
	if err != nil {
		return fmt.Errorf("reconcile: create crawl state temp file: %w", err)
	}
	tmp := tmpFile.Name()
	defer os.Remove(tmp)
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("reconcile: protect crawl state: %w", err)
	}
	if err := json.NewEncoder(tmpFile).Encode(state); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("reconcile: write crawl state: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("reconcile: sync crawl state: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("reconcile: close crawl state: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("reconcile: install crawl state: %w", err)
	}
	return nil
}

// removeStateTemps removes the files that saves left in the VFS root when their
// process was killed, which can be as large as the state. The caller holds the
// VFS lock, so none of them is still being written. Failing to is no reason to
// stop a crawl.
func removeStateTemps(root string) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), stateTempPrefix) {
			_ = os.Remove(filepath.Join(root, entry.Name()))
		}
	}
}

func clearState(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("reconcile: remove completed crawl state: %w", err)
	}
	return nil
}

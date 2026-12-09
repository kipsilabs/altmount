package prowlarr

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type releaseCorpusRow struct {
	Name       string
	Resolution string
	Source     string
	Codec      string
	Audio      string
	HDR        string
	Group      string
	Language   string
}

// loadReleaseCorpus reads testdata/releases.tsv, the golden corpus for the
// release-name parser. A "-" field means the value must be empty. The file is
// the regression record for the audit: 2160P, 1080i, bare WEB, DDP/Atmos,
// HEVC/AV1, DUAL groups, VFQ/VFF and clean groups.
func loadReleaseCorpus(tb testing.TB) []releaseCorpusRow {
	tb.Helper()
	file, err := os.Open(filepath.Join("testdata", "releases.tsv"))
	if err != nil {
		tb.Fatalf("open release corpus: %v", err)
	}
	defer file.Close()

	rows := make([]releaseCorpusRow, 0, 64)
	scanner := bufio.NewScanner(file)
	first := true
	for scanner.Scan() {
		line := scanner.Text()
		if first {
			first = false
			continue
		}
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 8 {
			tb.Fatalf("release corpus row has %d fields, want 8: %q", len(fields), line)
		}
		for i := range fields {
			if fields[i] == "-" {
				fields[i] = ""
			}
		}
		rows = append(rows, releaseCorpusRow{
			Name:       fields[0],
			Resolution: fields[1],
			Source:     fields[2],
			Codec:      fields[3],
			Audio:      fields[4],
			HDR:        fields[5],
			Group:      fields[6],
			Language:   fields[7],
		})
	}
	if err := scanner.Err(); err != nil {
		tb.Fatalf("read release corpus: %v", err)
	}
	if len(rows) == 0 {
		tb.Fatal("release corpus is empty")
	}
	return rows
}

func TestInferReleaseMetaCorpus(t *testing.T) {
	for _, row := range loadReleaseCorpus(t) {
		t.Run(row.Name, func(t *testing.T) {
			meta := InferReleaseMeta(row.Name)
			if meta.Resolution != row.Resolution ||
				meta.Quality != row.Source ||
				meta.Codec != row.Codec ||
				meta.Audio != row.Audio ||
				meta.HDR != row.HDR ||
				meta.Group != row.Group ||
				meta.Language != row.Language {
				t.Fatalf("InferReleaseMeta(%q)\n got resolution=%q source=%q codec=%q audio=%q hdr=%q group=%q language=%q\nwant resolution=%q source=%q codec=%q audio=%q hdr=%q group=%q language=%q",
					row.Name,
					meta.Resolution, meta.Quality, meta.Codec, meta.Audio, meta.HDR, meta.Group, meta.Language,
					row.Resolution, row.Source, row.Codec, row.Audio, row.HDR, row.Group, row.Language)
			}
		})
	}
}

func FuzzInferReleaseMeta(f *testing.F) {
	for _, row := range loadReleaseCorpus(f) {
		f.Add(row.Name)
	}
	f.Fuzz(func(t *testing.T, title string) {
		_ = InferReleaseMeta(title)
		_ = InferLanguage(title)
		_ = CarriesOriginalAudio(title)
	})
}

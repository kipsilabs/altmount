package prowlarr

import "testing"

func TestNormalizeReleaseName(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"Movie.2024.2160P.UHD.BLURAY.HEVC-GRP[rarbg]", "movie.2024.2160p.uhd.bluray.hevc-grp"},
		{"Movie.2024.1080P.WEB-DL.mkv", "movie.2024.1080p.web-dl"},
		{"Movie.2024.1080p.WEB-DL[rarbg].mkv", "movie.2024.1080p.web-dl"},
	}
	for _, tt := range tests {
		if got := normalizeReleaseName(tt.name); got != tt.want {
			t.Errorf("normalizeReleaseName(%q) = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestDetectResolution(t *testing.T) {
	tests := map[string]string{
		"Movie.2024.2160P.WEB-DL": "2160p",
		"Movie.2024.4K.WEB-DL":    "2160p",
		"Movie.2024.UHD.BLURAY":   "2160p",
		"Movie.2024.1080P.WEB-DL": "1080p",
		"Movie.2024.1080i.HDTV":   "1080i",
		"Movie.2024.720p.WEB-DL":  "720p",
		"Movie.2024.576p.DVDRip":  "576p",
		"Movie.2024.480p.DVDRip":  "480p",
	}
	for name, want := range tests {
		if got := detectResolution(normalizeReleaseName(name)); got != want {
			t.Errorf("resolution(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestDetectSource(t *testing.T) {
	tests := map[string]string{
		"Movie.2024.1080p.WEB-DL.x264":   "WEB-DL",
		"Movie.2024.1080p.WEBRip.x264":   "WEBRip",
		"Movie.2024.1080p.WEB.H264":      "WEB",
		"Movie.2024.1080p.BLURAY.x264":   "BluRay",
		"Movie.2024.2160p.UHD.BLURAY":    "BluRay",
		"Movie.2024.1080p.BluRay.REMUX":  "BluRay",
		"Movie.2024.1080p.REMUX":         "REMUX",
		"Movie.2024.1080i.HDTV":          "HDTV",
		"Movie.2024.1080p.BDRip.x264":    "BDRip",
		"Movie.2024.1080p.BRRip.x264":    "BRRip",
		"Movie.2024.480p.DVDRip.XviD":    "DVDRip",
		"Movie.2024.1080p.HDCAM.x264":    "HDCAM",
		"Movie.2024.1080p.CAM.x264":      "CAM",
		"Movie.2024.1080p.TS.x264":       "TS",
		"Movie.2024.1080p.TeleSync.x264": "TeleSync",
		"Movie.2024.480p.DVDScr":         "DVDScr",
		"Movie.2024.1080p.HDSCR.x264":    "HDSCR",
		"Movie.2024.1080p.PreDVDRip":     "PreDVDRip",
		"Movie.2024.1080p.TELECINE":      "TeleCine",
		"Movie.2024.1080p.TSRip":         "TSRip",
		"Movie.2024.1080p.WORKPRINT":     "WORKPRINT",
		"Movie.2024.1080p.HDTS":          "HDTS",
		"Movie.2024.2160p.UHD Blu-Ray":   "BluRay",
		"Movie.2024.480p.R5.XviD":        "R5",
	}
	for name, want := range tests {
		if got := detectSource(normalizeReleaseName(name)); got != want {
			t.Errorf("source(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestDetectCodec(t *testing.T) {
	tests := map[string]string{
		"Movie.2024.1080p.WEB-DL.H.264": "x264",
		"Movie.2024.1080p.WEB-DL.x264":  "x264",
		"Movie.2024.1080p.WEB-DL.AVC":   "x264",
		"Movie.2024.2160p.BluRay.H.265": "x265",
		"Movie.2024.2160p.BluRay.HEVC":  "x265",
		"Movie.2024.2160p.WEB-DL.AV1":   "AV1",
		"Movie.2024.480p.DVDRip.MPEG2":  "MPEG2",
		"Movie.2024.1080p.BluRay.VC-1":  "VC-1",
		"Movie.2024.480p.DVDRip.XviD":   "XviD",
	}
	for name, want := range tests {
		if got := detectCodec(normalizeReleaseName(name)); got != want {
			t.Errorf("codec(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestDetectAudio(t *testing.T) {
	tests := map[string]string{
		"Movie.2024.1080p.WEB-DL.DDP5.1":           "DDP 5.1",
		"Movie.2024.1080p.WEB-DL.DD+5.1":           "DDP 5.1",
		"Movie.2024.1080p.WEB-DL.EAC3.5.1":         "DDP 5.1",
		"Movie.2024.1080p.BluRay.TrueHD":           "TrueHD",
		"Movie.2024.1080p.BluRay.Atmos":            "Atmos",
		"Movie.2024.1080p.BluRay.TrueHD.Atmos.7.1": "TrueHD Atmos 7.1",
		"Movie.2024.1080p.WEB-DL.AAC5.1":           "AAC 5.1",
		"Movie.2024.1080p.WEB-DL.OPUS":             "OPUS",
		"Movie.2024.1080p.BluRay.DTS-HD.MA.5.1":    "DTS-HD MA 5.1",
		"Movie.2024.1080p.BluRay.DTS.5.1":          "DTS 5.1",
		"Movie.2024.1080p.WEB-DL.DD5.1":            "DD 5.1",
		"Movie.2024.1080p.WEB-DL.AC3.5.1":          "DD 5.1",
		"Movie.2024.1080p.WEB-DL.FLAC.2.0":         "FLAC 2.0",
		"Movie.2024.1080p.WEB-DL.MP3":              "MP3",
		"Movie.2024.1080p.WEB-DL.LPCM":             "PCM",
		"Movie.2024.1080p.WEB-DL.Dual-Audio":       "",
	}
	for name, want := range tests {
		if got := detectAudio(normalizeReleaseName(name)); got != want {
			t.Errorf("audio(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestDetectHDR(t *testing.T) {
	tests := map[string]string{
		"Movie.2024.2160p.BluRay.DV":           "DV",
		"Movie.2024.2160p.BluRay.DoVi":         "DV",
		"Movie.2024.2160p.BluRay.Dolby.Vision": "DV",
		"Movie.2024.2160p.BluRay.HDR10+":       "HDR10+",
		"Movie.2024.2160p.BluRay.HDR10Plus":    "HDR10+",
		"Movie.2024.2160p.BluRay.HDR10":        "HDR10",
		"Movie.2024.2160p.BluRay.HLG":          "HLG",
		"Movie.2024.2160p.BluRay.HDR":          "HDR",
		"Movie.2024.480p.DVDRip":               "",
	}
	for name, want := range tests {
		if got := detectHDR(normalizeReleaseName(name)); got != want {
			t.Errorf("hdr(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestInferLanguageTags(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"Movie.2024.1080p.WEB-DL.DUAL-SiGLA", "Dual"},
		{"Movie.2024.1080p.WEB-DL.DUAL-C76", "Dual"},
		{"Movie.2024.1080p.WEB-DL.DUAL-FLUX", "Dual"},
		{"Movie.2024.1080p.BluRay.VFF.x264-GRP", "French"},
		{"Movie.2024.1080p.BluRay.VFQ.x264-GRP", "French"},
		{"Movie.2024.1080p.BluRay.TRUEFRENCH.x264-GRP", "French"},
		{"Movie.2024.1080p.WEB-DL.MULTI", "Multi"},
		{"Movie.2024.1080p.WEB-DL.MULTI.SUBS", "Multi"},
		{"Movie.2024.1080p.WEB-DL.[Multiple Subtitle]", "Multi"},
		{"Movie.2024.1080p.WEB-DL.DUAL.AUDIO", "Dual Audio"},
		{"Movie.2024.1080p.WEB-DL.Dual-Audio", "Dual Audio"},
		{"Movie.2024.1080p.WEB-DL.VOSTFR", "French"},
		{"Movie.2024.1080p.WEB-DL.SUBFRENCH", "French"},
		{"Movie.2024.1080p.WEB-DL.FR+EN", "Dual"},
		{"Movie.2024.1080p.WEB-DL.GERMAN", "German"},
		{"Movie.2024.1080p.WEB-DL.ENG", "English"},
		{"Movie.2024.1080p.WEB-DL.rus.eng", "Russian"},
		{"Movie.2024.1080p.BluRay.DE.AC3-GRP", "German"},
		{"Movie.2024.1080p.BluRay.PT.AC3-GRP", "Portuguese"},
		{"Movie.2024.1080p.BluRay.JA.AC3-GRP", "Japanese"},
		{"Movie.2024.1080p.BluRay.KO.AC3-GRP", "Korean"},
		{"Movie.2024.1080p.BluRay.ZH.AC3-GRP", "Chinese"},
		{"Movie.2024.1080p.BluRay.RU.AC3-GRP", "Russian"},
		{"Movie.2024.1080p.WEB-DL", ""},
	}
	for _, tt := range tests {
		if got := InferLanguage(tt.name); got != tt.want {
			t.Errorf("InferLanguage(%q) = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestInferReleaseMeta(t *testing.T) {
	tests := []struct {
		name       string
		resolution string
		source     string
		codec      string
		audio      string
		hdr        string
		group      string
		language   string
	}{
		{
			"Knight.and.Day.2010.1080p.WEB-DL.DDP5.1.H.264-GRP",
			"1080p", "WEB-DL", "x264", "DDP 5.1", "", "GRP", "",
		},
		{
			"Movie.2024.2160P.UHD.BLURAY.HEVC.TRUEHD.ATMOS.DV-GROUP",
			"2160p", "BluRay", "x265", "TrueHD Atmos", "DV", "GROUP", "",
		},
		{
			"Movie.2024.1080P.WEB.H265.DDP5.1.DUAL-SiGLA",
			"1080p", "WEB", "x265", "DDP 5.1", "", "SiGLA", "Dual",
		},
		{
			"Movie.2024.1080p.BluRay.x264-GRP.PROPER",
			"1080p", "BluRay", "x264", "", "", "GRP", "",
		},
		{
			"Movie.2024.1080p.DDP5.1-VFQ",
			"1080p", "", "", "DDP 5.1", "", "", "French",
		},
		{
			"[SubsPlease] Show - 01 (1080p).mkv",
			"1080p", "", "", "", "", "SubsPlease", "",
		},
		{
			"Movie.2024.1080p.WEB-DL",
			"1080p", "WEB-DL", "", "", "", "", "",
		},
		{
			"Movie 2024 1080p WEB-DL ES",
			"1080p", "WEB-DL", "", "", "", "", "",
		},
		{
			"Movie.2024.1080p.WEB-DL-GRP",
			"1080p", "WEB-DL", "", "", "", "GRP", "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := InferReleaseMeta(tt.name)
			if meta.Resolution != tt.resolution || meta.Quality != tt.source ||
				meta.Codec != tt.codec || meta.Audio != tt.audio || meta.HDR != tt.hdr ||
				meta.Group != tt.group || meta.Language != tt.language {
				t.Fatalf("InferReleaseMeta(%q) = %+v, want resolution=%q source=%q codec=%q audio=%q hdr=%q group=%q language=%q",
					tt.name, meta, tt.resolution, tt.source, tt.codec, tt.audio, tt.hdr, tt.group, tt.language)
			}
		})
	}
}

// A compound token at the end of a name is not a release group. Only the group
// is asserted here, because audio labels for the same token may differ between
// branches while the group verdict must not.
func TestGroupIgnoresTokenTails(t *testing.T) {
	for _, tt := range []struct {
		name, want string
	}{
		// Compound tokens at the end of a name are not a group.
		{"Movie.2024.1080p.WEB-DL", ""},
		{"Movie 2024 1080p WEB-DL ES", ""},
		{"Movie.2024.1080p.BluRay.DTS-ES.6.1", ""},
		{"Movie.2024.1080p.BluRay.DTS-HD", ""},
		{"Movie.2024.1080p.BluRay.DTS-HD.MA.5.1", ""},
		{"Movie.2024.1080p.BluRay.DTS-X", ""},
		{"Movie.2024.1080p.Blu-Ray", ""},
		{"Movie.2024.1080p.WEB-Rip", ""},
		{"Movie.2024.1080p.AC-3", ""},
		{"Movie.2024.1080p.H-264", ""},
		{"Movie.2024.1080p.WEB-DL-ES", "ES"},
		// A real group whose name looks like a token tail is kept.
		{"Movie.2024.1080p.BluRay.x264-DL", "DL"},
		{"Movie.2024.1080p.BluRay.x264-ES", "ES"},
		{"Movie.2024.1080p.BluRay.x264-HD", "HD"},
		{"Movie.2024.1080p.BluRay.x264-X.Men", "X.Men"},
		// A compound token earlier in the title does not reject the group.
		{"Movie.WEB-DL.x264-DL", "DL"},
		{"Movie.2024.1080p.WEB-DL-GRP", "GRP"},
		{"Movie.2024.1080p.BluRay.x264-SiGLA", "SiGLA"},
		// Leading bracket groups may contain spaces.
		{"[Anime Time] Show - 01 (1080p)", "Anime Time"},
		{"[Erai raws] Show - 01 [1080p]", "Erai raws"},
		// A leading bracket is an explicit group, not an inferred token tail.
		{"[DL] Movie.2024.1080p.WEB-DL", "DL"},
		{"[HD] Movie.2024.1080p.BluRay.DTS-HD", "HD"},
		// Only a complete technical tail is rejected; longer group names stay.
		{"Movie.2024.1080p.WEB-DLush", "DLush"},
		{"Movie.2024.1080p.BluRay.DTS-ESPN", "ESPN"},
		// PTN glues a trailing bracket group on; keep the token before it.
		{"Movie.2024.1080p.Blu-ray.x264-NTb [TAoE]", "NTb"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := InferReleaseMeta(tt.name).Group; got != tt.want {
				t.Errorf("InferReleaseMeta(%q).Group = %q, want %q", tt.name, got, tt.want)
			}
		})
	}
}

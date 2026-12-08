package prowlarr

import (
	"reflect"
	"testing"
)

func TestInferLanguageInfo(t *testing.T) {
	tests := []struct {
		name   string
		class  string
		audio  []string
		subs   []string
		tags   []string
		label  string
		origin bool
	}{
		{"Movie.2024.1080p.WEB-DL", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Movie.2024.1080p.WEB-DL.MULTI", LanguageClassMulti, nil, nil, []string{"MULTI"}, "Multi", true},
		{"Movie.2024.1080p.WEB-DL.MULTI.FRENCH", LanguageClassMulti, []string{"French"}, nil, []string{"MULTI"}, "Multi", true},
		{"Movie.2024.1080p.WEB-DL.DUAL", LanguageClassDual, nil, nil, []string{"DUAL"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.DUAL.AUDIO", LanguageClassDual, nil, nil, []string{"DUAL AUDIO"}, "Dual Audio", true},
		{"Movie.2024.1080p.WEB-DL.DUAL.FRENCH", LanguageClassDual, []string{"French"}, nil, []string{"DUAL"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.FR+EN", LanguageClassDual, []string{"French", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.VFF", LanguageClassDubbed, []string{"French"}, nil, []string{"VFF"}, "French", false},
		{"Movie.2024.1080p.WEB-DL.VFQ", LanguageClassDubbed, []string{"French"}, nil, []string{"VFQ"}, "French", false},
		{"Movie.2024.1080p.WEB-DL.TRUEFRENCH", LanguageClassDubbed, []string{"French"}, nil, []string{"TRUEFRENCH"}, "French", false},
		{"Movie.2024.1080p.WEB-DL.GERMAN", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		{"Movie.2024.1080p.WEB-DL.DUBBED", LanguageClassDubbed, nil, nil, []string{"DUBBED"}, "Dubbed", false},
		{"Movie.2024.1080p.WEB-DL.VOSTFR", LanguageClassSubbed, nil, []string{"French"}, []string{"VOSTFR"}, "French", true},
		{"Movie.2024.1080p.WEB-DL.VOSTFRA", LanguageClassSubbed, nil, []string{"French"}, []string{"VOSTFR"}, "French", true},
		{"Movie.2024.1080p.WEB-DL.SUBFRENCH", LanguageClassSubbed, nil, []string{"French"}, []string{"SUBFRENCH"}, "French", true},
		{"Movie.2024.1080p.WEB-DL.SUBFR", LanguageClassSubbed, nil, []string{"French"}, []string{"SUBFRENCH"}, "French", true},
		{"Movie.2024.1080p.WEB-DL.FRSUBS", LanguageClassSubbed, nil, []string{"French"}, []string{"FRSUBS"}, "French", true},
		{"Movie.2024.1080p.WEB-DL.MULTI.SUBS", LanguageClassSubbed, nil, nil, []string{"MULTI-SUB"}, "Multi", true},
		{"Movie.2024.1080p.WEB-DL.[Multiple Subtitle]", LanguageClassSubbed, nil, nil, []string{"MULTI-SUB"}, "Multi", true},
		{"Movie.2024.1080p.WEB-DL.VOF", LanguageClassOriginal, []string{"French"}, nil, []string{"VOF"}, "", true},
		{"Movie.2024.1080p.WEB-DL.JA+EN", LanguageClassDual, []string{"Japanese", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.[DUAL]", LanguageClassDual, nil, nil, []string{"DUAL"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.ITA-ENG", LanguageClassDual, []string{"Italian", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.FR-EN", LanguageClassDual, []string{"French", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.DE", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		// An English-only tag is the original audio; a French or German tag is not.
		{"Movie.2020.ENG.1080p.BluRay", LanguageClassDubbed, []string{"English"}, nil, nil, "English", true},
		{"Movie.2020.1080p.WEB-DL.EN.x264", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Movie.2020.FRENCH.1080p.BluRay", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		// Lower-case codes after the year still name a language.
		{"Movie.2020.de.1080p.BluRay", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		{"Movie.2020.fr.1080p", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		{"Movie.2020.cast.1080p", LanguageClassDubbed, []string{"Spanish"}, nil, nil, "Spanish", false},
		{"Movie 2020 🇪🇸 1080p", LanguageClassDubbed, []string{"Spanish"}, nil, nil, "Spanish", false},
		// Title words before the technical part are not language tags.
		{"The.Polish.Bride.2020.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Turkish.Delight.1973.720p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Hindi.Medium.2017.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Arabic.Nights.2020.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"The.Dutch.Girl.2020.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Le.Comte.de.Monte.Cristo.2024.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Cast.Away.2000.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Dan.Browns.The.Lost.Symbol.S01E01.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Pol.Pot.2024.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Tai.Chi.2020.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Kor.2019.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Spa.2020.1080p.WEB", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Fre.Lance.2020", LanguageClassOriginal, nil, nil, nil, "", true},
		{"The.Rus.2020.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Ger.Man.2020", LanguageClassOriginal, nil, nil, nil, "", true},
		// A tag directly before the technical tail is kept even when it comes
		// before the first year, season, resolution or source.
		{"Movie.GERMAN.1080p.BluRay-GRP", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		{"Movie.FRENCH.720p.HDTV.x264-GRP", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		{"Movie.TRUEFRENCH.DVDRip.XviD-GRP", LanguageClassDubbed, []string{"French"}, nil, []string{"TRUEFRENCH"}, "French", false},
		{"Movie.FRENCH.HDLight.1080p", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		{"Movie.German.DL.1080p", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		{"Some.Title.German.AC3.DVDRip.XviD-GRP", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		{"Show.FRENCH.S01E01", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		{"Anime.Show.Episode.5.FRENCH.480p", LanguageClassDubbed, []string{"French"}, nil, nil, "French", false},
		{"Movie.Spanish.WEB-DL", LanguageClassDubbed, []string{"Spanish"}, nil, nil, "Spanish", false},
		// With no technical part and more than one token there is nothing that
		// proves a language word is a tag rather than title text.
		{"The.Polish.Bride", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Some Title German", LanguageClassOriginal, nil, nil, nil, "", true},
		// A year-like number inside the title does not pull a title word in.
		{"Movie.2049.Polish.Bride.2020.1080p", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Movie.2020.1080p.WEB.H264-NL", LanguageClassOriginal, nil, nil, nil, "", true},
		// DTS-ES is an audio profile, not the Spanish "ES" code.
		{"Movie.2024.1080p.BluRay.DTS-ES.6.1-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info := InferLanguageInfo(tt.name)
			if info.Class != tt.class || !reflect.DeepEqual(info.Audio, tt.audio) || !reflect.DeepEqual(info.Subs, tt.subs) || !reflect.DeepEqual(info.Tags, tt.tags) {
				t.Fatalf("InferLanguageInfo(%q) = %+v, want class=%q audio=%v subs=%v tags=%v", tt.name, info, tt.class, tt.audio, tt.subs, tt.tags)
			}
			if label := InferLanguage(tt.name); label != tt.label {
				t.Fatalf("InferLanguage(%q) = %q, want %q", tt.name, label, tt.label)
			}
			if got := CarriesOriginalAudio(tt.name); got != tt.origin {
				t.Fatalf("CarriesOriginalAudio(%q) = %v, want %v", tt.name, got, tt.origin)
			}
		})
	}
}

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
		{"Movie.2024.1080p.WEB-DL.MULTI.SUBS", LanguageClassSubbed, nil, nil, []string{"MULTI-SUB"}, "", true},
		{"Movie.2024.1080p.WEB-DL.[Multiple Subtitle]", LanguageClassSubbed, nil, nil, []string{"MULTI-SUB"}, "", true},
		{"Movie.2024.1080p.WEB-DL.VOF", LanguageClassOriginal, []string{"French"}, nil, []string{"VOF"}, "", true},
		{"Movie.2024.1080p.WEB-DL.JA+EN", LanguageClassDual, []string{"Japanese", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.[DUAL]", LanguageClassDual, nil, nil, []string{"DUAL"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.ITA-ENG", LanguageClassDual, []string{"Italian", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.FR-EN", LanguageClassDual, []string{"French", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.DE", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		// Title words that used to read as language codes: "de" is German under
		// the old rule, "Cast"/"Dan"/"Pol" are the Spanish/Danish/Polish codes.
		{"Le.Comte.de.Monte.Cristo.2024.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Cast.Away.2000.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Dan.Browns.The.Lost.Symbol.S01E01.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Pol.Pot.2024.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Tai.Chi.2020.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		// DTS-ES is an audio profile, not the Spanish "ES" code.
		{"Movie.2024.1080p.BluRay.DTS-ES.6.1-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Movie.2024.1080p.WEB-DL.ITA-ENG", LanguageClassDual, []string{"Italian", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.FR-EN", LanguageClassDual, []string{"French", "English"}, nil, []string{"LANG-PAIR"}, "Dual", true},
		{"Movie.2024.1080p.WEB-DL.DE", LanguageClassDubbed, []string{"German"}, nil, nil, "German", false},
		// Title words that used to read as language codes: "de" is German by
		// the old rule, "Cast"/"Dan"/"Pol" are the Spanish/Danish/Polish codes.
		{"Le.Comte.de.Monte.Cristo.2024.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Cast.Away.2000.1080p.BluRay-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Dan.Browns.The.Lost.Symbol.S01E01.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Pol.Pot.2024.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
		{"Tai.Chi.2020.1080p.WEB-GRP", LanguageClassOriginal, nil, nil, nil, "", true},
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

package prowlarr

import (
	"regexp"
	"strings"
)

// Language classes for the ranker. The class is the only thing the scorer
// needs: a dub does not carry the original audio, while a multi/dual release
// or an original-audio release with subtitles does.
const (
	LanguageClassOriginal = "original"
	LanguageClassMulti    = "multi"
	LanguageClassDual     = "dual"
	LanguageClassDubbed   = "dubbed"
	LanguageClassSubbed   = "subbed"
)

// LanguageInfo is the structured language verdict for one release.
type LanguageInfo struct {
	Class string   // original, multi, dual, dubbed or subbed
	Audio []string // audio languages named by the release, e.g. ["French"]
	Subs  []string // subtitle languages proved by the release, e.g. ["French"]
	Tags  []string // scene tags found: MULTI, DUAL, VFF, VOSTFR, DUBBED, ...
}

var (
	multiSubtitleSpanPattern = regexp.MustCompile(`(?i)\b(?:multiple[ ._-]?subtitle[s]?|multi[ ._-]?subs?|multisub)\b`)
	multiAudioTagPattern     = regexp.MustCompile(`(?i)\b(?:multi|multilingual|multi[ ._-]?lang(?:uage)?s?)\b`)
	dualAudioTagPattern      = regexp.MustCompile(`(?i)\bdual[ ._-]?audio\b`)
	dualTagPattern           = regexp.MustCompile(`(?i)\bdual\b`)
	dubbedTagPattern         = regexp.MustCompile(`(?i)\b(?:dub|dubbed)\b`)
	originalFrenchTagPattern = regexp.MustCompile(`(?i)\b(?:vof|voq)\b`)

	// Subtitle spans are removed before audio-language extraction. VOSTFR and
	// SUBFRENCH prove French subtitles, not a French audio track; MULTI.SUBS
	// and [Multiple Subtitle] are not audio MULTI either.
	vostfrSpanPattern      = regexp.MustCompile(`(?i)\bvost(?:[ ._-]?fr[ea]?)?\b`)
	subFrenchSpanPattern   = regexp.MustCompile(`(?i)\bsub[ ._-]?fr(?:a|ench)?\b`)
	frenchSubsSpanPattern  = regexp.MustCompile(`(?i)\b(?:fr[ ._-]?subs?|french[ ._-]?subs?)\b`)
	englishSubsSpanPattern = regexp.MustCompile(`(?i)\beng(?:lish)?[ ._-]?subs?\b`)
	subtitleSpanPattern    = regexp.MustCompile(`(?i)\b(?:vost(?:[ ._-]?fr[ea]?)?|sub[ ._-]?fr(?:a|ench)?|fr[ ._-]?subs?|french[ ._-]?subs?|eng(?:lish)?[ ._-]?subs?|multiple[ ._-]?subtitle[s]?|multi[ ._-]?subs?|multisub)\b`)

	languagePairPattern     = regexp.MustCompile(`(?i)\b([a-z]{2})[ ._+-]*\+[ ._+-]*([a-z]{2})\b`)
	fullLanguagePairPattern = regexp.MustCompile(`(?i)\b(english|french|german|italian|spanish|portuguese|japanese|korean|chinese|russian)[ ._+-]*\+[ ._+-]*(english|french|german|italian|spanish|portuguese|japanese|korean|chinese|russian)\b`)

	vffTagPattern        = regexp.MustCompile(`(?i)\bvff2?\b`)
	vfqTagPattern        = regexp.MustCompile(`(?i)\bvfq2?\b`)
	vfiTagPattern        = regexp.MustCompile(`(?i)\bvfi\b`)
	vf2TagPattern        = regexp.MustCompile(`(?i)\bvf2\b`)
	trueFrenchTagPattern = regexp.MustCompile(`(?i)\btrue[ ._-]?french\b`)
)

type languageRule struct {
	re    *regexp.Regexp
	label string
}

// Order is the display preference when a release names more than one
// language. French first because this fork's primary audience is French;
// English last as the old matcher did.
var audioLanguageRules = []languageRule{
	{regexp.MustCompile(`(?i)\b(?:french|francais|français|fre|fra|vf|vff2?|vfi|vfq2?|vf2|true[ ._-]?french|vof|voq)\b`), "French"},
	{regexp.MustCompile(`(?i)\b(?:spanish|spa|esp|castellano|cast)\b`), "Spanish"},
	{regexp.MustCompile(`(?i)\b(?:german|ger|deu|deutsch)\b|(?:^|[.\s_-])de(?:[.\s_-]|$)`), "German"},
	{regexp.MustCompile(`(?i)\b(?:italian|ita)\b`), "Italian"},
	{regexp.MustCompile(`(?i)\b(?:portuguese|por|pt-br|ptbr)\b|(?:^|[.\s_-])pt(?:[.\s_-]|$)`), "Portuguese"},
	{regexp.MustCompile(`(?i)\b(?:japanese|jpn)\b|(?:^|[.\s_-])ja(?:[.\s_-]|$)`), "Japanese"},
	{regexp.MustCompile(`(?i)\b(?:korean|kor)\b|(?:^|[.\s_-])ko(?:[.\s_-]|$)`), "Korean"},
	{regexp.MustCompile(`(?i)\b(?:chinese|chi|zho|zh-hans|zh-hant|zh-tw)\b|(?:^|[.\s_-])zh(?:[.\s_-]|$)`), "Chinese"},
	{regexp.MustCompile(`(?i)\b(?:russian|rus)\b|(?:^|[.\s_-])ru(?:[.\s_-]|$)`), "Russian"},
	{regexp.MustCompile(`(?i)\b(?:dutch|dut|nld)\b|(?:^|[.\s_-])nl(?:[.\s_-]|$)`), "Dutch"},
	{regexp.MustCompile(`(?i)\b(?:polish|pol)\b|(?:^|[.\s_-])pl(?:[.\s_-]|$)`), "Polish"},
	{regexp.MustCompile(`(?i)\b(?:swedish|swe)\b`), "Swedish"},
	{regexp.MustCompile(`(?i)\b(?:norwegian|nor)\b`), "Norwegian"},
	{regexp.MustCompile(`(?i)\b(?:danish|dan)\b`), "Danish"},
	{regexp.MustCompile(`(?i)\b(?:finnish|fin)\b`), "Finnish"},
	{regexp.MustCompile(`(?i)\b(?:turkish|tur)\b`), "Turkish"},
	{regexp.MustCompile(`(?i)\b(?:ukrainian|ukr)\b`), "Ukrainian"},
	{regexp.MustCompile(`(?i)\b(?:arabic|ara)\b`), "Arabic"},
	{regexp.MustCompile(`(?i)\b(?:hindi|hin)\b`), "Hindi"},
	{regexp.MustCompile(`(?i)\b(?:english|eng)\b`), "English"},
}

// InferLanguageInfo returns the structured language verdict for a release.
func InferLanguageInfo(title string) LanguageInfo {
	text := normalizeReleaseName(title)
	subtitleSpans := subtitleSpanPattern.FindAllString(text, -1)
	audioText := subtitleSpanPattern.ReplaceAllString(text, " ")

	audio := extractAudioLanguages(audioText)
	for _, language := range pairLanguages(audioText) {
		audio = appendLanguage(audio, language)
	}
	subs := extractSubtitleLanguages(subtitleSpans)

	// VOF/VOQ mark an originally French release, not a dub. Remove only those
	// markers before deciding whether a language tag makes this a dub; a
	// French dub tag beside a VOF marker still counts as a dub.
	dubText := originalFrenchTagPattern.ReplaceAllString(audioText, " ")
	dubAudio := extractAudioLanguages(dubText)
	dubbed := len(dubAudio) > 0 || dubbedTagPattern.MatchString(audioText)

	multi := multiAudioTagPattern.MatchString(audioText)
	pair := languagePairPattern.MatchString(audioText) || fullLanguagePairPattern.MatchString(audioText)
	dual := dualTagPattern.MatchString(audioText) || pair
	subbed := len(subtitleSpans) > 0

	class := LanguageClassOriginal
	switch {
	case multi:
		class = LanguageClassMulti
	case dual:
		class = LanguageClassDual
	case dubbed:
		class = LanguageClassDubbed
	case subbed:
		class = LanguageClassSubbed
	}

	tags := languageTags(text, audioText, pair)
	return LanguageInfo{Class: class, Audio: audio, Subs: subs, Tags: tags}
}

func extractAudioLanguages(text string) []string {
	var languages []string
	for _, rule := range audioLanguageRules {
		if rule.re.MatchString(text) {
			languages = append(languages, rule.label)
		}
	}
	return languages
}

func extractSubtitleLanguages(spans []string) []string {
	var languages []string
	seen := make(map[string]bool, 2)
	for _, span := range spans {
		switch {
		case vostfrSpanPattern.MatchString(span), subFrenchSpanPattern.MatchString(span), frenchSubsSpanPattern.MatchString(span):
			if !seen["French"] {
				seen["French"] = true
				languages = append(languages, "French")
			}
		case englishSubsSpanPattern.MatchString(span):
			if !seen["English"] {
				seen["English"] = true
				languages = append(languages, "English")
			}
		}
	}
	return languages
}

func languageTags(text, audioText string, pair bool) []string {
	var tags []string
	if multiSubtitleSpanPattern.MatchString(text) {
		tags = append(tags, "MULTI-SUB")
	}
	if multiAudioTagPattern.MatchString(audioText) {
		tags = append(tags, "MULTI")
	}
	switch {
	case dualAudioTagPattern.MatchString(audioText):
		tags = append(tags, "DUAL AUDIO")
	case dualTagPattern.MatchString(audioText):
		tags = append(tags, "DUAL")
	case pair:
		tags = append(tags, "LANG-PAIR")
	}
	if vffTagPattern.MatchString(audioText) {
		tags = append(tags, "VFF")
	}
	if vfqTagPattern.MatchString(audioText) {
		tags = append(tags, "VFQ")
	}
	if vfiTagPattern.MatchString(audioText) {
		tags = append(tags, "VFI")
	}
	if vf2TagPattern.MatchString(audioText) {
		tags = append(tags, "VF2")
	}
	if trueFrenchTagPattern.MatchString(audioText) {
		tags = append(tags, "TRUEFRENCH")
	}
	if originalFrenchTagPattern.MatchString(audioText) {
		tags = append(tags, "VOF")
	}
	if vostfrSpanPattern.MatchString(text) {
		tags = append(tags, "VOSTFR")
	}
	if subFrenchSpanPattern.MatchString(text) {
		tags = append(tags, "SUBFRENCH")
	}
	if frenchSubsSpanPattern.MatchString(text) {
		tags = append(tags, "FRSUBS")
	}
	if dubbedTagPattern.MatchString(audioText) {
		tags = append(tags, "DUBBED")
	}
	return tags
}

var isoLanguageLabels = map[string]string{
	"en": "English", "eng": "English",
	"fr": "French", "fre": "French", "fra": "French",
	"de": "German", "ger": "German", "deu": "German",
	"it": "Italian", "ita": "Italian",
	"es": "Spanish", "spa": "Spanish", "esp": "Spanish",
	"pt": "Portuguese", "por": "Portuguese",
	"ja": "Japanese", "jpn": "Japanese",
	"ko": "Korean", "kor": "Korean",
	"zh": "Chinese", "chi": "Chinese", "zho": "Chinese",
	"ru": "Russian", "rus": "Russian",
	"nl": "Dutch", "dut": "Dutch", "nld": "Dutch",
	"pl": "Polish", "pol": "Polish",
	"sv": "Swedish", "swe": "Swedish",
	"no": "Norwegian", "nor": "Norwegian",
	"da": "Danish", "dan": "Danish",
	"fi": "Finnish", "fin": "Finnish",
	"tr": "Turkish", "tur": "Turkish",
	"uk": "Ukrainian", "ukr": "Ukrainian",
	"ar": "Arabic", "ara": "Arabic",
	"hi": "Hindi", "hin": "Hindi",
}

func pairLanguages(text string) []string {
	var languages []string
	for _, match := range languagePairPattern.FindAllStringSubmatch(text, -1) {
		for _, code := range match[1:] {
			if label := isoLanguageLabels[strings.ToLower(code)]; label != "" {
				languages = appendLanguage(languages, label)
			}
		}
	}
	return languages
}

func appendLanguage(languages []string, want string) []string {
	for _, language := range languages {
		if strings.EqualFold(language, want) {
			return languages
		}
	}
	return append(languages, want)
}

// languageDisplayLabel is the short label the stream display keeps showing.
// The structured audio/subs lists are for the P2 display tokens.
func languageDisplayLabel(info LanguageInfo) string {
	switch info.Class {
	case LanguageClassMulti:
		return "Multi"
	case LanguageClassDual:
		if containsLanguageTag(info.Tags, "DUAL AUDIO") {
			return "Dual Audio"
		}
		return "Dual"
	case LanguageClassDubbed:
		if len(info.Audio) > 0 {
			return info.Audio[0]
		}
		return "Dubbed"
	case LanguageClassSubbed:
		if len(info.Subs) > 0 {
			return info.Subs[0]
		}
		return ""
	default:
		return ""
	}
}

func containsLanguageTag(tags []string, want string) bool {
	for _, tag := range tags {
		if strings.EqualFold(tag, want) {
			return true
		}
	}
	return false
}

// inferLanguageTag keeps the P0 callers (group cleanup, InferLanguage) on the
// same model.
func inferLanguageTag(title string) string {
	return languageDisplayLabel(InferLanguageInfo(title))
}

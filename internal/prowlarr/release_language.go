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

	// "+" is not a title-word character, so that pair form is matched in any
	// case. A dash pair must be uppercase, like the short codes below: "ITA-ENG"
	// is a pair, while title words such as "Cast.Away" are not.
	plusPairPattern         = regexp.MustCompile(`(?i)\b([a-z]{2,3})\s*\+\s*([a-z]{2,3})\b`)
	dashPairPattern         = regexp.MustCompile(`\b([A-Z]{2,3})[-._]([A-Z]{2,3})\b`)
	fullLanguagePairPattern = regexp.MustCompile(`(?i)\b(english|french|german|italian|spanish|portuguese|japanese|korean|chinese|russian)[ ._+-]*\+[ ._+-]*(english|french|german|italian|spanish|portuguese|japanese|korean|chinese|russian)\b`)

	vffTagPattern        = regexp.MustCompile(`(?i)\bvff2?\b`)
	vfqTagPattern        = regexp.MustCompile(`(?i)\bvfq2?\b`)
	vfiTagPattern        = regexp.MustCompile(`(?i)\bvfi\b`)
	vf2TagPattern        = regexp.MustCompile(`(?i)\bvf2\b`)
	trueFrenchTagPattern = regexp.MustCompile(`(?i)\btrue[ ._-]?french\b`)
)

// languageRule matches one language. The ci pattern holds full names and
// codes that are not words in any language we ship; the cs pattern holds the
// short codes that are also ordinary words, such as "de" (French, Spanish and
// Portuguese) or "cast" (English). Those match in uppercase only, because a
// release name writes a language tag in capitals.
type languageRule struct {
	ci    *regexp.Regexp
	cs    *regexp.Regexp
	label string
}

func (r languageRule) matches(text string) bool {
	if r.ci != nil && r.ci.MatchString(text) {
		return true
	}
	return r.cs != nil && r.cs.MatchString(text)
}

// Order is the display preference when a release names more than one
// language. French first because this fork's primary audience is French;
// English last as the old matcher did.
var audioLanguageRules = []languageRule{
	{ci: regexp.MustCompile(`(?i)\b(?:french|francais|français|true[ ._-]?french|fre|fra|vf|vff2?|vfi|vfq2?|vf2|vof|voq)\b`), cs: regexp.MustCompile(`\bFR\b`), label: "French"},
	{ci: regexp.MustCompile(`(?i)\b(?:spanish|castellano|spa|esp)\b`), cs: regexp.MustCompile(`\bCAST\b`), label: "Spanish"},
	{ci: regexp.MustCompile(`(?i)\b(?:german|deutsch|ger|deu)\b`), cs: regexp.MustCompile(`\bDE\b`), label: "German"},
	{ci: regexp.MustCompile(`(?i)\b(?:italian|ita)\b`), label: "Italian"},
	{ci: regexp.MustCompile(`(?i)\b(?:portuguese|pt-?br)\b`), cs: regexp.MustCompile(`\b(?:POR|PT)\b`), label: "Portuguese"},
	{ci: regexp.MustCompile(`(?i)\b(?:japanese|jpn)\b`), cs: regexp.MustCompile(`\bJA\b`), label: "Japanese"},
	{ci: regexp.MustCompile(`(?i)\b(?:korean|kor)\b`), cs: regexp.MustCompile(`\bKO\b`), label: "Korean"},
	{ci: regexp.MustCompile(`(?i)\b(?:chinese|zho|zh[-_](?:hans|hant|tw))\b`), cs: regexp.MustCompile(`\b(?:CHI|ZH)\b`), label: "Chinese"},
	{ci: regexp.MustCompile(`(?i)\b(?:russian|rus)\b`), cs: regexp.MustCompile(`\bRU\b`), label: "Russian"},
	{ci: regexp.MustCompile(`(?i)\b(?:dutch|dut|nld)\b`), cs: regexp.MustCompile(`\bNL\b`), label: "Dutch"},
	{ci: regexp.MustCompile(`(?i)\bpolish\b`), cs: regexp.MustCompile(`\bPOL\b`), label: "Polish"},
	{ci: regexp.MustCompile(`(?i)\bswedish\b`), cs: regexp.MustCompile(`\bSWE\b`), label: "Swedish"},
	{ci: regexp.MustCompile(`(?i)\bnorwegian\b`), cs: regexp.MustCompile(`\bNOR\b`), label: "Norwegian"},
	{ci: regexp.MustCompile(`(?i)\bdanish\b`), cs: regexp.MustCompile(`\bDAN\b`), label: "Danish"},
	{ci: regexp.MustCompile(`(?i)\bfinnish\b`), cs: regexp.MustCompile(`\bFIN\b`), label: "Finnish"},
	{ci: regexp.MustCompile(`(?i)\bturkish\b`), cs: regexp.MustCompile(`\bTUR\b`), label: "Turkish"},
	{ci: regexp.MustCompile(`(?i)\bukrainian\b`), cs: regexp.MustCompile(`\bUKR\b`), label: "Ukrainian"},
	{ci: regexp.MustCompile(`(?i)\barabic\b`), cs: regexp.MustCompile(`\bARA\b`), label: "Arabic"},
	{ci: regexp.MustCompile(`(?i)\bhindi\b`), cs: regexp.MustCompile(`\bHIN\b`), label: "Hindi"},
	{ci: regexp.MustCompile(`(?i)\b(?:english|eng)\b`), cs: regexp.MustCompile(`\bEN\b`), label: "English"},
}

// InferLanguageInfo returns the structured language verdict for a release.
func InferLanguageInfo(title string) LanguageInfo {
	text := stripReleaseDecorations(title)
	subtitleSpans := subtitleSpanPattern.FindAllString(text, -1)
	audioText := subtitleSpanPattern.ReplaceAllString(text, " ")

	audio := extractAudioLanguages(audioText)
	pairs := detectedPairLanguages(audioText)
	for _, language := range pairs {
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
	pair := len(pairs) > 0 || fullLanguagePairPattern.MatchString(audioText)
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
		if rule.matches(text) {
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

// detectedPairLanguages returns the languages of every pair whose two codes are
// both known languages. The map lookup is what keeps WEB-DL, HDR-DV and other
// hyphenated tags from reading as language pairs.
func detectedPairLanguages(text string) []string {
	var languages []string
	consider := func(first, second string) {
		a := isoLanguageLabels[strings.ToLower(first)]
		b := isoLanguageLabels[strings.ToLower(second)]
		if a == "" || b == "" {
			return
		}
		languages = appendLanguage(languages, a)
		languages = appendLanguage(languages, b)
	}
	for _, match := range plusPairPattern.FindAllStringSubmatch(text, -1) {
		consider(match[1], match[2])
	}
	for _, match := range dashPairPattern.FindAllStringSubmatch(text, -1) {
		consider(match[1], match[2])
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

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

// languageRule matches one language. Codes match in any case because release
// names write them in lower case as often as in capitals ("de", "cast"); a
// title word that happens to spell one is kept out by languageZone.
type languageRule struct {
	re    *regexp.Regexp
	label string
}

// nonYearZonePattern marks the technical part of a release name: a
// season/episode marker, a resolution, a source, an audio codec, or the German
// "DL" dual-language tag. A bare year is deliberately absent, because a
// language-looking word directly before a year is usually a title ("Tai.Chi").
var nonYearZonePattern = regexp.MustCompile(`(?i)\b(?:S\d{1,3}(?:E\d{1,4})?|\d{3,4}[pi]|WEB[- .]?DL|WEBRip|WEB|BluRay|BDRip|BRRip|DVDRip|HDLight|HDL|HDTV|HDTS|HDSCR|UHD|REMUX|TELECINE|TSRip|WORKPRINT|PreDVDRip|AC3|EAC3|DTS(?:-HD(?:[ .]?MA|[ .]?HRA)?)?|TrueHD|Atmos|AAC|DDP|DD|FLAC|MP3|OPUS|DL)\b`)

// releaseYearPattern finds the release year in a name without a technical
// marker, so "Movie.GERMAN.2020" still reads German from the tail.
var releaseYearPattern = regexp.MustCompile(`\b(?:19|20)\d{2}\b`)

// languageZone returns the part of a release name where a language tag may
// appear: the technical tail plus any language tokens that sit directly before
// it. A title word such as "Polish" in The.Polish.Bride stays out, while a tag
// before the resolution ("Movie.GERMAN.1080p") is kept.
func languageZone(text string) string {
	start := 0
	hasMarker := false
	if loc := nonYearZonePattern.FindStringIndex(text); loc != nil {
		start = extendLanguageStart(text, loc[0])
		hasMarker = true
	} else if years := releaseYearPattern.FindAllStringIndex(text, -1); len(years) > 0 {
		start = years[len(years)-1][0]
		hasMarker = true
	}
	if !hasMarker && !isSingleToken(text) {
		// No technical part and more than one token: a language word here is as
		// likely a title word ("The.Polish.Bride") as a tag, so read nothing.
		// A single token is a group candidate ("VFQ") that cleanGroup tests.
		return ""
	}
	text = text[start:]
	if match := trailingGroupTokenPattern.FindStringSubmatch(text); len(match) > 1 && !frenchTrailingTagPattern.MatchString(match[1]) {
		text = trailingGroupTokenPattern.ReplaceAllString(text, "")
	}
	return text
}

func isSingleToken(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return true
	}
	for i := 0; i < len(trimmed); i++ {
		if isReleaseSeparator(trimmed[i]) {
			return false
		}
	}
	return true
}

// extendLanguageStart walks back over the tokens directly before the technical
// tail and keeps the language ones, so "GERMAN" in "Movie.GERMAN.1080p" is in
// the zone while "Polish" in "The.Polish.Bride.2020" is not.
func extendLanguageStart(text string, start int) int {
	for {
		i := start
		for i > 0 && isReleaseSeparator(text[i-1]) {
			i--
		}
		j := i
		for j > 0 && !isReleaseSeparator(text[j-1]) {
			j--
		}
		if j == i || !matchesLanguageToken(text[j:i]) {
			return start
		}
		start = j
	}
}

func isReleaseSeparator(b byte) bool {
	switch b {
	case '.', '-', '_', ' ', '\t', '[', ']', '(', ')', '{', '}':
		return true
	}
	return false
}

func matchesLanguageToken(token string) bool {
	for _, rule := range audioLanguageRules {
		if rule.re.MatchString(token) {
			return true
		}
	}
	return false
}

// trailingGroupTokenPattern matches a single trailing "-GROUP" token. It stops
// at a dot, so "-DL.GERMAN" keeps the language tag after the source.
var trailingGroupTokenPattern = regexp.MustCompile(`-\s*([A-Za-z0-9]+)\s*$`)

var frenchTrailingTagPattern = regexp.MustCompile(`(?i)^(?:vff2?|vfq2?|vfi|vf2|vof|voq)$`)

// Order is the display preference when a release names more than one
// language. French first because this fork's primary audience is French;
// English last as the old matcher did.
var audioLanguageRules = []languageRule{
	{re: regexp.MustCompile(`(?i)\b(?:french|francais|français|true[ ._-]?french|fre|fra|fr|vf|vff2?|vfi|vfq2?|vf2|vof|voq)\b|🇫🇷`), label: "French"},
	{re: regexp.MustCompile(`(?i)\b(?:spanish|castellano|spa|esp|cast)\b|🇪🇸`), label: "Spanish"},
	{re: regexp.MustCompile(`(?i)\b(?:german|deutsch|ger|deu|de)\b|🇩🇪`), label: "German"},
	{re: regexp.MustCompile(`(?i)\b(?:italian|ita)\b|🇮🇹`), label: "Italian"},
	{re: regexp.MustCompile(`(?i)\b(?:portuguese|por|pt|pt-?br)\b|🇵🇹|🇧🇷`), label: "Portuguese"},
	{re: regexp.MustCompile(`(?i)\b(?:japanese|jpn|ja)\b|🇯🇵`), label: "Japanese"},
	{re: regexp.MustCompile(`(?i)\b(?:korean|kor|ko)\b|🇰🇷`), label: "Korean"},
	{re: regexp.MustCompile(`(?i)\b(?:chinese|chi|zho|zh|zh[-_](?:hans|hant|tw))\b|🇨🇳|🇹🇼`), label: "Chinese"},
	{re: regexp.MustCompile(`(?i)\b(?:russian|rus|ru)\b|🇷🇺`), label: "Russian"},
	{re: regexp.MustCompile(`(?i)\b(?:dutch|dut|nld|nl)\b`), label: "Dutch"},
	{re: regexp.MustCompile(`(?i)\b(?:polish|pol)\b`), label: "Polish"},
	{re: regexp.MustCompile(`(?i)\b(?:swedish|swe)\b`), label: "Swedish"},
	{re: regexp.MustCompile(`(?i)\b(?:norwegian|nor)\b`), label: "Norwegian"},
	{re: regexp.MustCompile(`(?i)\b(?:danish|dan)\b`), label: "Danish"},
	{re: regexp.MustCompile(`(?i)\b(?:finnish|fin)\b`), label: "Finnish"},
	{re: regexp.MustCompile(`(?i)\b(?:turkish|tur)\b`), label: "Turkish"},
	{re: regexp.MustCompile(`(?i)\b(?:ukrainian|ukr|uk)\b`), label: "Ukrainian"},
	{re: regexp.MustCompile(`(?i)\b(?:arabic|ara)\b`), label: "Arabic"},
	{re: regexp.MustCompile(`(?i)\b(?:hindi|hin)\b`), label: "Hindi"},
	{re: regexp.MustCompile(`(?i)\b(?:english|eng)\b`), label: "English"},
}

// InferLanguageInfo returns the structured language verdict for a release.
func InferLanguageInfo(title string) LanguageInfo {
	text := stripReleaseDecorations(title)
	subtitleSpans := subtitleSpanPattern.FindAllString(text, -1)
	audioText := subtitleSpanPattern.ReplaceAllString(text, " ")

	audio := extractAudioLanguages(languageZone(audioText))
	pairs := detectedPairLanguages(audioText)
	for _, language := range pairs {
		audio = appendLanguage(audio, language)
	}
	subs := extractSubtitleLanguages(subtitleSpans)

	// VOF/VOQ mark an originally French release, not a dub. Remove only those
	// markers before deciding whether a language tag makes this a dub; a
	// French dub tag beside a VOF marker still counts as a dub.
	dubText := originalFrenchTagPattern.ReplaceAllString(audioText, " ")
	dubAudio := extractAudioLanguages(languageZone(dubText))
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
		if containsLanguageTag(info.Tags, "MULTI-SUB") {
			return "Multi"
		}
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

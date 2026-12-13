package prowlarr

import (
	"regexp"
	"strings"

	parsetorrentname "github.com/middelink/go-parse-torrent-name"
)

// This file owns the technical fields of a release name: resolution, source,
// codec, audio, HDR and release group. The third-party parser still supplies
// the title and year, which it does well; everything it predates (DDP, Atmos,
// AV1, HDR10+, 2160p in upper case, clean groups) is matched here against a
// normalised token view instead of PTN's 2019 regex table.

var releaseExtensionPattern = regexp.MustCompile(`(?i)\.(?:mkv|mp4|avi|m4v|m2ts|ts)$`)

var releaseSiteSuffixPattern = regexp.MustCompile(`(?i)\s*\[(?:rarbg|eztv|ettv|tgx|torrentgalaxy|yts|yify|1337x|nyaa|zooqle|limetorrents|kickass|kat|sportscult|torrenting)\]\s*$`)

var trailingReleaseTagPattern = regexp.MustCompile(`(?i)(?:[ ._-]+(?:proper|repack|rerip|extended|internal|read[ ._-]?nfo|nfo|dc|cut|remastered|uncut|unrated))+$`)

var resolutionPatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\b(?:2160p|4k|uhd)\b`), "2160p"},
	{regexp.MustCompile(`\b1080p\b`), "1080p"},
	{regexp.MustCompile(`\b1080i\b`), "1080i"},
	{regexp.MustCompile(`\b720p\b`), "720p"},
	{regexp.MustCompile(`\b576p\b`), "576p"},
	{regexp.MustCompile(`\b480p\b`), "480p"},
	{regexp.MustCompile(`\b360p\b`), "360p"},
}

var sourcePatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\bweb[ ._-]?dl\b`), "WEB-DL"},
	{regexp.MustCompile(`\bweb[ ._-]?rip\b`), "WEBRip"},
	{regexp.MustCompile(`\bweb\b`), "WEB"},
	{regexp.MustCompile(`\buhd[ ._-]?bluray\b|\bbluray\b`), "BluRay"},
	{regexp.MustCompile(`\bbdremux\b`), "BluRay"},
	{regexp.MustCompile(`\bbdrip\b`), "BDRip"},
	{regexp.MustCompile(`\bbrrip\b`), "BRRip"},
	{regexp.MustCompile(`\bbd25\b|\bbd50\b|\bbdmv\b`), "BluRay"},
	{regexp.MustCompile(`\bremux\b`), "REMUX"},
	{regexp.MustCompile(`\bhdtv\b`), "HDTV"},
	{regexp.MustCompile(`\bhdrip\b`), "HDRip"},
	{regexp.MustCompile(`\bdvdrip\b`), "DVDRip"},
	{regexp.MustCompile(`\bdvdscr\b|\bscreener\b|\bscr\b`), "DVDScr"},
	{regexp.MustCompile(`\bdvd\b`), "DVD"},
	{regexp.MustCompile(`\bhdcam\b`), "HDCAM"},
	{regexp.MustCompile(`\bcamrip\b|\bcam\b`), "CAM"},
	{regexp.MustCompile(`\b(?:hd-?)?ts\b`), "TS"},
	{regexp.MustCompile(`\btelesync\b`), "TeleSync"},
	{regexp.MustCompile(`\bhdtc\b`), "HDTC"},
	{regexp.MustCompile(`\br5\b`), "R5"},
}

var codecPatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\b(?:x265|h[ ._-]?265|hevc)\b`), "x265"},
	{regexp.MustCompile(`\b(?:x264|h[ ._-]?264|avc)\b`), "x264"},
	{regexp.MustCompile(`\bav1\b`), "AV1"},
	{regexp.MustCompile(`\bmpeg[ ._-]?2\b`), "MPEG2"},
	{regexp.MustCompile(`\bvc[ ._-]?1\b`), "VC-1"},
	{regexp.MustCompile(`\bxvid\b`), "XviD"},
}

var hdrPatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\b(?:dv|dovi|dolby[ ._-]?vision)\b`), "DV"},
	{regexp.MustCompile(`\b(?:hdr10\+|hdr10plus)`), "HDR10+"},
	{regexp.MustCompile(`\bhdr10\b`), "HDR10"},
	{regexp.MustCompile(`\bhlg\b`), "HLG"},
	{regexp.MustCompile(`\bhdr\b`), "HDR"},
}

var audioChannelPattern = regexp.MustCompile(`(?:^|[^0-9])([1-7]\.[01]|[1-7]ch)(?:[^0-9]|$)`)

// The optional channel suffix in each pattern exists so a token glued to its
// channels ("DDP5.1", "AAC5.1") still ends on a word boundary. The label never
// takes the channel from here; detectAudio appends audioChannelPattern's find
// exactly once.
var audioCodecPatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\btruehd(?:[ ._-]?[1-7]\.[01])?\b`), "TrueHD"},
	{regexp.MustCompile(`\bdts[ ._-]?x(?:[ ._-]?[1-7]\.[01])?\b`), "DTS:X"},
	{regexp.MustCompile(`\bdts[ ._-]?hd[ ._-]?ma(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD MA"},
	{regexp.MustCompile(`\bdts[ ._-]?hd(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD"},
	{regexp.MustCompile(`\b(?:ddp|dd\+|e[ ._-]?ac[ ._-]?3)(?:[ ._-]?[1-7]\.[01])?\b`), "DDP"},
	{regexp.MustCompile(`\b(?:dd|ac[ ._-]?3)(?:[ ._-]?[1-7]\.[01])?\b`), "DD"},
	{regexp.MustCompile(`\baac(?:[ ._-]?[1-7]\.[01])?\b`), "AAC"},
	{regexp.MustCompile(`\bflac(?:[ ._-]?[1-7]\.[01])?\b`), "FLAC"},
	{regexp.MustCompile(`\bopus(?:[ ._-]?[1-7]\.[01])?\b`), "OPUS"},
	{regexp.MustCompile(`\bmp3(?:[ ._-]?[1-7]\.[01])?\b`), "MP3"},
	{regexp.MustCompile(`\b(?:lpcm|pcm)(?:[ ._-]?[1-7]\.[01])?\b`), "PCM"},
	{regexp.MustCompile(`\bdts(?:[ ._-]?[1-7]\.[01])?\b`), "DTS"},
}

var atmosPattern = regexp.MustCompile(`\batmos\b`)

var leadingBracketGroupPattern = regexp.MustCompile(`^\s*\[([^\]]+)\]`)
var trailingGroupPattern = regexp.MustCompile(`-\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*$`)

// normalizeReleaseName is the single normalisation pass every technical
// matcher reads. It keeps bracket segments, strips trailing site tags and the
// file extension, and lowercases the result so the old parser's case-sensitive
// resolution checks (2160P, 1080P) stop dropping fields.
func normalizeReleaseName(title string) string {
	name := strings.TrimSpace(title)
	name = releaseExtensionPattern.ReplaceAllString(name, "")
	name = releaseSiteSuffixPattern.ReplaceAllString(name, "")
	name = releaseExtensionPattern.ReplaceAllString(name, "")
	return strings.ToLower(name)
}

func firstMatch(patterns []struct {
	re    *regexp.Regexp
	label string
}, text string) string {
	for _, pattern := range patterns {
		if pattern.re.MatchString(text) {
			return pattern.label
		}
	}
	return ""
}

func detectResolution(text string) string { return firstMatch(resolutionPatterns, text) }

func detectSource(text string) string { return firstMatch(sourcePatterns, text) }

func detectCodec(text string) string { return firstMatch(codecPatterns, text) }

func detectHDR(text string) string { return firstMatch(hdrPatterns, text) }

func detectAudio(text string) string {
	codec := firstMatch(audioCodecPatterns, text)
	if codec == "" {
		if atmosPattern.MatchString(text) {
			codec = "Atmos"
		}
	} else if atmosPattern.MatchString(text) {
		codec += " Atmos"
	}
	if codec == "" {
		return ""
	}
	if match := audioChannelPattern.FindStringSubmatch(text); len(match) > 1 {
		return codec + " " + match[1]
	}
	return codec
}

// detectGroup returns the release group when it survives the three filters:
// strip trailing release tags, strip site/extension tails, and reject a value
// that is really a language or technical token. PTN's raw Group is only a
// seed; a leading [Group] bracket covers anime names PTN leaves empty.
func detectGroup(title string, info *parsetorrentname.TorrentInfo) string {
	candidates := make([]string, 0, 2)
	if info != nil && strings.TrimSpace(info.Group) != "" {
		candidates = append(candidates, info.Group)
	}
	if match := leadingBracketGroupPattern.FindStringSubmatch(title); len(match) > 1 {
		candidates = append(candidates, match[1])
	}
	if match := trailingGroupPattern.FindStringSubmatch(title); len(match) > 1 {
		candidates = append(candidates, match[1])
	}
	for _, candidate := range candidates {
		if group := cleanGroup(candidate); group != "" {
			return group
		}
	}
	return ""
}

var knownReleaseSites = map[string]bool{
	"rarbg": true, "eztv": true, "ettv": true, "tgx": true, "torrentgalaxy": true,
	"yts": true, "yify": true, "1337x": true, "nyaa": true, "zooqle": true,
	"limetorrents": true, "kickass": true, "kat": true, "sportscult": true, "torrenting": true,
}

func knownReleaseSite(group string) bool {
	return knownReleaseSites[strings.ToLower(strings.TrimSpace(group))]
}

func cleanGroup(raw string) string {
	group := strings.TrimSpace(raw)
	group = strings.Trim(group, "-. []()")
	group = releaseExtensionPattern.ReplaceAllString(group, "")
	for {
		next := trailingReleaseTagPattern.ReplaceAllString(group, "")
		next = strings.Trim(next, "-. []()")
		if next == group {
			break
		}
		group = next
	}
	if group == "" {
		return ""
	}
	lower := strings.ToLower(group)
	if knownReleaseSite(lower) {
		return ""
	}
	if inferLanguageTag(lower) != "" ||
		detectResolution(lower) != "" ||
		detectSource(lower) != "" ||
		detectCodec(lower) != "" ||
		detectAudio(lower) != "" ||
		detectHDR(lower) != "" {
		return ""
	}
	return group
}

// inferLanguageTag replaces the old bare substring hunt with token-boundary
// rules. It fixes .DUAL-GROUP (the old rules only knew .dual. / -dual-),
// VFQ/VFF alone, and [Multiple Subtitle] being read as a MULTI audio release.
func inferLanguageTag(title string) string {
	text := normalizeReleaseName(title)
	audioText := multiSubtitleSpanPattern.ReplaceAllString(text, " ")

	if multiAudioTagPattern.MatchString(audioText) {
		return "Multi"
	}
	if dualAudioTagPattern.MatchString(audioText) {
		return "Dual Audio"
	}
	if dualTagPattern.MatchString(audioText) {
		return "Dual"
	}
	for _, rule := range languageTagRules {
		if rule.re.MatchString(audioText) {
			return rule.label
		}
	}
	return ""
}

var (
	// Subtitle spans must not count as an audio MULTI. Both "MULTI.SUBS" and
	// "[Multiple Subtitle]" are removed before the audio tag test.
	multiSubtitleSpanPattern = regexp.MustCompile(`(?i)\b(?:multiple[ ._-]?subtitle[s]?|multi[ ._-]?subs?|multisub)\b`)
	multiAudioTagPattern     = regexp.MustCompile(`(?i)\b(?:multi|multilingual|multi[ ._-]?lang(?:uage)?s?)\b`)
	dualAudioTagPattern      = regexp.MustCompile(`(?i)\bdual[ ._-]?audio\b`)
	dualTagPattern           = regexp.MustCompile(`(?i)(?:^|[.\s_-])dual(?:$|[.\s_-])`)
)

var languageTagRules = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`(?i)\b(?:spanish|esp|spa|castellano|cast)\b`), "Spanish"},
	{regexp.MustCompile(`(?i)\b(?:french|francais|français|fre|fra|vf|vff2?|vfi|vfq2?|vf2|true[ ._-]?french|vostfr|vost[ ._-]?fr|sub[ ._-]?french|fr[ ._-]?subs?|fr)\b`), "French"},
	{regexp.MustCompile(`(?i)\b(?:german|ger|deu|deutsch)\b|(?:^|[.\s_-])de(?:[.\s_-]|$)`), "German"},
	{regexp.MustCompile(`(?i)\b(?:italian|ita)\b`), "Italian"},
	{regexp.MustCompile(`(?i)\b(?:portuguese|por|pt-br|ptbr)\b|(?:^|[.\s_-])pt(?:[.\s_-]|$)`), "Portuguese"},
	{regexp.MustCompile(`(?i)\b(?:japanese|jpn)\b|(?:^|[.\s_-])ja(?:[.\s_-]|$)`), "Japanese"},
	{regexp.MustCompile(`(?i)\b(?:korean|kor)\b|(?:^|[.\s_-])ko(?:[.\s_-]|$)`), "Korean"},
	{regexp.MustCompile(`(?i)\b(?:chinese|chi|zho|zh-hans|zh-hant|zh-tw)\b|(?:^|[.\s_-])zh(?:[.\s_-]|$)`), "Chinese"},
	{regexp.MustCompile(`(?i)\b(?:russian|rus)\b|(?:^|[.\s_-])ru(?:[.\s_-]|$)`), "Russian"},
	{regexp.MustCompile(`(?i)\b(?:english|eng)\b`), "English"},
}

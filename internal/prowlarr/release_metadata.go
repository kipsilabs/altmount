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
	{regexp.MustCompile(`\buhd[ ._-]?blu[ ._-]?ray\b|\bblu[ ._-]?ray\b`), "BluRay"},
	{regexp.MustCompile(`\bbdremux\b`), "BluRay"},
	{regexp.MustCompile(`\bbdrip\b`), "BDRip"},
	{regexp.MustCompile(`\bbrrip\b`), "BRRip"},
	{regexp.MustCompile(`\bbd25\b|\bbd50\b|\bbdmv\b`), "BluRay"},
	{regexp.MustCompile(`\bremux\b`), "REMUX"},
	{regexp.MustCompile(`\bhdtv\b`), "HDTV"},
	{regexp.MustCompile(`\bhdrip\b`), "HDRip"},
	{regexp.MustCompile(`\bdvdrip\b`), "DVDRip"},
	{regexp.MustCompile(`\bdvdscr\b|\bscreener\b|\bscr\b`), "DVDScr"},
	{regexp.MustCompile(`\bhdscr\b`), "HDSCR"},
	{regexp.MustCompile(`\b(?:predvdrip|pdvd)\b`), "PreDVDRip"},
	{regexp.MustCompile(`\bworkprint\b`), "WORKPRINT"},
	{regexp.MustCompile(`\bdvd\b`), "DVD"},
	{regexp.MustCompile(`\bhdcam\b`), "HDCAM"},
	{regexp.MustCompile(`\bcamrip\b|\bcam\b`), "CAM"},
	{regexp.MustCompile(`\bhdts\b`), "HDTS"},
	{regexp.MustCompile(`\b(?:hd-?)?ts\b`), "TS"},
	{regexp.MustCompile(`\btelesync\b`), "TeleSync"},
	{regexp.MustCompile(`\btelecine\b`), "TeleCine"},
	{regexp.MustCompile(`\btsrip\b`), "TSRip"},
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
	{regexp.MustCompile(`\bvp9\b`), "VP9"},
	{regexp.MustCompile(`\bdivx\b`), "DivX"},
}

var hdrPatterns = []struct {
	re    *regexp.Regexp
	label string
}{
	{regexp.MustCompile(`\b(?:dv|dovi|dolby[ ._-]?vision)\b`), "DV"},
	{regexp.MustCompile(`\b(?:hdr10\+|hdr10plus|hdr10p)`), "HDR10+"},
	{regexp.MustCompile(`\bhdr10\b`), "HDR10"},
	{regexp.MustCompile(`\bhlg\b`), "HLG"},
	{regexp.MustCompile(`\bhdr\b`), "HDR"},
	{regexp.MustCompile(`\bsdr\b`), "SDR"},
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
	{regexp.MustCompile(`\btrue[ .-]?hd(?:[ ._-]?[1-7]\.[01])?\b`), "TrueHD"},
	{regexp.MustCompile(`\bdts[ ._-]?x(?:[ ._-]?[1-7]\.[01])?\b`), "DTS:X"},
	{regexp.MustCompile(`\bdts[ ._-]?hd[ ._-]?ma(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD MA"},
	{regexp.MustCompile(`\bdts[ ._-]?hd[ ._-]?(?:hra|hi)(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD HRA"},
	{regexp.MustCompile(`\bdts[ ._-]?hd(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD"},
	{regexp.MustCompile(`\bdts[ ._-]?es(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-ES"},
	{regexp.MustCompile(`\bxll(?:[ ._-]?[1-7]\.[01])?\b`), "DTS-HD MA"},
	{regexp.MustCompile(`\b(?:ddp|dd\+|e[ ._-]?ac[ ._-]?3)(?:[ ._-]?[1-7]\.[01])?\b`), "DDP"},
	{regexp.MustCompile(`\b(?:dd|ac[ ._-]?3)(?:[ ._-]?[1-7]\.[01])?\b`), "DD"},
	{regexp.MustCompile(`\baac(?:[ ._-]?[1-7]\.[01])?\b`), "AAC"},
	{regexp.MustCompile(`\bflac(?:[ ._-]?[1-7]\.[01])?\b`), "FLAC"},
	{regexp.MustCompile(`\bopus(?:[ ._-]?[1-7]\.[01])?\b`), "OPUS"},
	{regexp.MustCompile(`\bmp3(?:[ ._-]?[1-7]\.[01])?\b`), "MP3"},
	{regexp.MustCompile(`\b(?:lpcm|pcm)(?:[ ._-]?[1-7]\.[01])?\b`), "PCM"},
	{regexp.MustCompile(`\bdts(?:[ ._-]?[1-7]\.[01])?\b`), "DTS"},
}

var atmosPattern = regexp.MustCompile(`\batmos(?:[ ._-]?[1-7]\.[01])?\b`)
var ddpaPattern = regexp.MustCompile(`\bddpa(?:[ ._-]?[1-7]\.[01])?\b`)

var leadingBracketGroupPattern = regexp.MustCompile(`^\s*\[([^\]]+)\]`)
var trailingGroupPattern = regexp.MustCompile(`-\s*([A-Za-z0-9][A-Za-z0-9._]*)\s*$`)

// stripReleaseDecorations removes the file extension and trailing site tag
// from a release name without changing its case, because the language matcher
// treats uppercase short codes as tags and title-case words as title text.
func stripReleaseDecorations(title string) string {
	name := strings.TrimSpace(title)
	name = releaseExtensionPattern.ReplaceAllString(name, "")
	name = releaseSiteSuffixPattern.ReplaceAllString(name, "")
	name = releaseExtensionPattern.ReplaceAllString(name, "")
	return name
}

// normalizeReleaseName is the single normalisation pass every technical
// matcher reads. It keeps bracket segments, strips trailing site tags and the
// file extension, and lowercases the result so the old parser's case-sensitive
// resolution checks (2160P, 1080P) stop dropping fields.
func normalizeReleaseName(title string) string {
	return strings.ToLower(stripReleaseDecorations(title))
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
	switch {
	case codec == "" && ddpaPattern.MatchString(text):
		codec = "DDP Atmos"
	case codec == "" && atmosPattern.MatchString(text):
		codec = "Atmos"
	case codec != "" && atmosPattern.MatchString(text):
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
	type candidate struct {
		raw         string
		fromBracket bool
	}
	candidates := make([]candidate, 0, 3)
	if info != nil && strings.TrimSpace(info.Group) != "" {
		candidates = append(candidates, candidate{raw: info.Group})
	}
	if match := leadingBracketGroupPattern.FindStringSubmatch(title); len(match) > 1 {
		candidates = append(candidates, candidate{raw: match[1], fromBracket: true})
	}
	if match := trailingGroupPattern.FindStringSubmatch(title); len(match) > 1 {
		candidates = append(candidates, candidate{raw: match[1]})
	}
	for _, c := range candidates {
		if group := cleanGroup(c.raw, c.fromBracket, title); group != "" {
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

// compoundGroupTails are hyphenated source and audio tokens whose tail PTN and
// the trailing-group pattern report as the group when a name ends in the token
// itself ("...1080p.WEB-DL" -> "DL"). A tail counts only when the title spells
// its prefix, so a real group named DL, ES, HD or X.Men is kept.
var compoundGroupTails = []struct {
	prefix string
	tail   string
}{
	{"web", "dl"}, {"web", "rip"}, {"blu", "ray"},
	{"dts", "es"}, {"dts", "hd"}, {"dts", "x"},
	{"h", "264"}, {"h", "265"}, {"ac", "3"},
}

// completeCompoundTail reports whether group is the complete technical tail,
// optionally followed by a technical suffix such as ".6.1" or ".MA.5.1".
// A letter or digit immediately after the tail is part of the group name, so
// WEB-DLush and DTS-ESPN keep DLush and ESPN.
func completeCompoundTail(group, tail string) bool {
	if !strings.HasPrefix(group, tail) {
		return false
	}
	if len(group) == len(tail) {
		return true
	}
	next := group[len(tail)]
	return (next < '0' || next > '9') && (next < 'a' || next > 'z')
}

// compoundTokenTail reports whether group is the tail of a compound token the
// title ends with. The match is anchored at the end of the name so a token
// earlier in the title cannot reject a real trailing group.
func compoundTokenTail(group, title string) bool {
	lower := strings.ToLower(strings.TrimSpace(group))
	if lower == "" {
		return false
	}
	title = strings.ToLower(stripReleaseDecorations(title))
	for _, token := range compoundGroupTails {
		if !completeCompoundTail(lower, token.tail) {
			continue
		}
		for _, sep := range []string{"-", ".", "_", " "} {
			if strings.HasSuffix(title, token.prefix+sep+lower) {
				return true
			}
		}
	}
	return false
}

func cleanGroup(raw string, fromBracket bool, title string) string {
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
	// "NTb [TAoE]" carries a trailing bracket group glued on by PTN; the token
	// before it is the real group.
	if cut := strings.Index(group, " ["); cut > 0 {
		group = strings.TrimSpace(group[:cut])
	}
	if group == "" {
		return ""
	}
	// A release group is one token, except a leading [Group] bracket, whose
	// name may contain spaces ("[Anime Time]"). Spaces in any other candidate
	// come from a token tail that PTN glued on ("WEB-DL ES").
	if !fromBracket && strings.ContainsAny(group, " \t") {
		return ""
	}
	lower := strings.ToLower(group)
	if knownReleaseSite(lower) || (!fromBracket && compoundTokenTail(group, title)) {
		return ""
	}
	if inferLanguageTag(group) != "" ||
		detectResolution(lower) != "" ||
		detectSource(lower) != "" ||
		detectCodec(lower) != "" ||
		detectAudio(lower) != "" ||
		detectHDR(lower) != "" {
		return ""
	}
	return group
}

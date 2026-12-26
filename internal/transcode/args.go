// Package transcode turns a stream grant's play decision into ffmpeg runs
// that write one HLS rendition of an item.
package transcode

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/scan"
)

// SegmentSeconds is the HLS segment length of an encode, which forces a
// keyframe every SegmentSeconds; a remux groups source GOPs into segments of
// about this length (KeyframeTimeline).
const SegmentSeconds = 6

// LiveSegmentSeconds is the HLS segment length of a relayed live channel:
// shorter than an item's, so a channel starts sooner.
const LiveSegmentSeconds = 4

// LiveInput is the -i of a live run: the relay pipes the upstream bytes into
// ffmpeg's stdin, so ffmpeg never opens a URL.
const LiveInput = "pipe:0"

// LiveAudio is the audio of every live run: stereo AAC, which every browser
// decodes, whatever the channel carries (often AC-3 or MP2).
var LiveAudio = AudioSpec{
	Codec:    AudioAAC,
	Channels: 2,
	Kbps:     128,
}

// PlaylistName is the playlist ffmpeg writes in the output directory of an
// encode. The session serves its own precomputed playlist, never this one.
const PlaylistName = "ffmpeg.m3u8"

// InitName is the fMP4 init segment ffmpeg writes beside the segments.
const InitName = "init.mp4"

// UnixInput is the input off Windows: the item file opened by the session
// and handed to ffmpeg as its fd 3, so ffmpeg never opens a path by name.
const UnixInput = "/dev/fd/3"

// seekLead is how far before a remux segment's keyframe a restart seeks, in
// seconds: the keyframe times are printed to the microsecond, and a seek a
// hair past the keyframe would drop it.
const seekLead = 0.001

// fragmentFlags make each fMP4 segment of a remux a run of moof+mdat
// fragments after the shared init.mp4, timed from the source clock
// (frag_discont, and no shift to zero) so a restart's segments line up with
// the first run's.
const fragmentFlags = "movflags=+frag_keyframe+empty_moov+default_base_moof+frag_discont" +
	":avoid_negative_ts=disabled"

var (
	// ErrInvalidSpec means the play decision cannot be turned into a run.
	ErrInvalidSpec = errors.New("transcode: invalid play")
	// ErrUnknownFacts means the play needs a media fact the scan did not
	// record, or one that is out of bounds.
	ErrUnknownFacts = errors.New("transcode: media facts unknown")
)

// Mode is how the item reaches the client.
type Mode string

const (
	// ModeDirect serves the file as it is; it runs no ffmpeg.
	ModeDirect    Mode = "direct"
	ModeRemux     Mode = "remux"
	ModeTranscode Mode = "transcode"
)

// Segment is the HLS segment container.
type Segment string

const (
	SegmentTS   Segment = "ts"
	SegmentFMP4 Segment = "fmp4"
)

// VideoCodec is the output video codec; VideoCopy keeps the source stream.
type VideoCodec string

const (
	VideoCopy VideoCodec = "copy"
	VideoH264 VideoCodec = "h264"
	VideoHEVC VideoCodec = "hevc"
)

// AudioCodec is the output audio codec; AudioCopy keeps the source stream.
type AudioCodec string

const (
	AudioCopy AudioCodec = "copy"
	AudioAAC  AudioCodec = "aac"
)

// Spec is one play decision. The session maps a grant's play claim onto it;
// Args checks every field, so an unknown enum value is refused, never passed
// on.
type Spec struct {
	Mode    Mode
	Segment Segment
	Video   VideoSpec
	Audio   AudioSpec
}

// VideoSpec is the video output. Height and Kbps are 0 with VideoCopy.
type VideoSpec struct {
	Codec VideoCodec
	// Height is the target height in pixels; the source is never upscaled.
	Height int
	Kbps   int
}

// AudioSpec is the audio output. Channels and Kbps are read with AudioAAC.
type AudioSpec struct {
	// Index is ffprobe's stream index in the file (scan.AudioStream.Index).
	Index    int
	Codec    AudioCodec
	Channels int
	Kbps     int
}

// SubtitleOutput is one WebVTT file a subtitle extraction writes.
type SubtitleOutput struct {
	// Index is ffprobe's stream index of an embedded text subtitle.
	Index int
	File  string
}

// textSubtitleCodecs are the embedded subtitle codecs ffmpeg converts to
// WebVTT; image subtitles would need burn-in.
var textSubtitleCodecs = []string{
	"subrip",
	"srt",
	"ass",
	"ssa",
	"webvtt",
	"mov_text",
	"text",
}

// Input is the -i argument for the item on goos: UnixInput off Windows, else
// the absolute path the session verified, since Windows has no /dev/fd.
func Input(goos, verifiedPath string) string {
	if goos == "windows" {
		return verifiedPath
	}

	return UnixInput
}

// Args is the ffmpeg argv (no shell, no binary) that writes spec as HLS
// segments into outDir, cut where timeline says, starting at segment
// startSegment. encoder is read only for ModeTranscode and must be the one
// ChooseEncoder gave for spec.Video.Codec. A transcode takes GridTimeline, a
// remux the KeyframeTimeline of the item's own keyframes. It fails with
// ErrInvalidSpec for an invalid or direct play or a segment outside the
// timeline, ErrNoEncoder for an encoder it cannot drive, and ErrUnknownFacts
// when the encode needs a fact the scan lacks.
func Args(
	spec Spec,
	facts scan.Facts,
	encoder capability.Encoder,
	timeline Timeline,
	input string,
	startSegment int,
	outDir string,
) ([]string, error) {
	// 1. Refuse what cannot run before building anything.
	if err := spec.validate(); err != nil {
		return nil, err
	}

	if startSegment < 0 || startSegment >= timeline.Count() {
		return nil, fmt.Errorf("%w: segment %d of %d", ErrInvalidSpec, startSegment, timeline.Count())
	}

	if facts.VideoCodec == "" {
		return nil, fmt.Errorf("%w: no video stream", ErrUnknownFacts)
	}

	if !hasAudioStream(facts, spec.Audio.Index) {
		return nil, fmt.Errorf("%w: stream %d is no audio stream", ErrInvalidSpec, spec.Audio.Index)
	}

	device := []string{}
	video := []string{
		"-c:v", "copy",
	}

	if spec.Mode == ModeTranscode {
		var err error

		device, video, err = encodeArgs(spec.Video, facts, encoder, SegmentSeconds)
		if err != nil {
			return nil, err
		}
	}

	// Apple players accept HEVC in fMP4 only under the hvc1 tag.
	if spec.Segment == SegmentFMP4 && outputCodec(spec.Video, facts) == string(VideoHEVC) {
		video = append(video, "-tag:v", "hvc1")
	}

	// 2. Input: device setup and the seek are input options. A remux seeks
	// just before its keyframe and drops what precedes the seek point
	// (-copypriorss 0), so the run opens on exactly that keyframe.
	args := []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "error",
		"-y",
	}
	args = append(args, device...)

	if startSegment > 0 {
		seek := timeline.Starts[startSegment]
		if spec.Mode == ModeRemux {
			seek -= seekLead
			video = append(video, "-copypriorss", "0")
		}

		args = append(args, "-ss", seconds(seek))
	}

	// 0:V:0 is the first video stream that is not an attached picture.
	args = append(args,
		"-protocol_whitelist", "file,pipe",
		"-i", input,
		"-map", "0:V:0",
		"-map", "0:"+strconv.Itoa(spec.Audio.Index),
	)

	// 3. Streams.
	args = append(args, video...)
	args = append(args, audioArgs(spec.Audio)...)

	// 4. Output; -copyts keeps source time, so a restart's segments carry the
	// timestamps the first run's would have.
	args = append(args,
		"-copyts",
		"-avoid_negative_ts", "disabled",
	)

	if spec.Mode == ModeRemux {
		return append(args, segmentArgs(spec.Segment, timeline, startSegment, outDir)...), nil
	}

	return append(args, hlsArgs(spec.Segment, startSegment, outDir)...), nil
}

// SubtitleArgs is the ffmpeg argv that extracts every one of outputs, each
// an embedded text subtitle stream of the item, to its WebVTT file in one
// read of the item. It fails with ErrInvalidSpec when outputs is empty or
// names a stream that is not a text subtitle.
func SubtitleArgs(facts scan.Facts, input string, outputs []SubtitleOutput) ([]string, error) {
	if len(outputs) == 0 {
		return nil, fmt.Errorf("%w: no subtitle to extract", ErrInvalidSpec)
	}

	args := []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "error",
		"-y",
		"-protocol_whitelist", "file,pipe",
		"-i", input,
	}

	for _, output := range outputs {
		if !hasTextSubtitle(facts, output.Index) {
			return nil, fmt.Errorf("%w: stream %d is no text subtitle", ErrInvalidSpec, output.Index)
		}

		args = append(args,
			"-map", "0:"+strconv.Itoa(output.Index),
			"-c:s", "webvtt",
			"-f", "webvtt",
			output.File,
		)
	}

	return args, nil
}

// RecordArgs is the ffmpeg argv of a recording: MPEG-TS from its stdin
// (LiveInput), the only thing it may open, cut at keyframes into an EVENT
// playlist of .ts segments in outDir. The video and every audio stream are
// copied, never encoded.
func RecordArgs(outDir string) []string {
	return []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "error",
		"-y",
		"-protocol_whitelist", "pipe",
		"-f", "mpegts",
		"-i", LiveInput,
		"-map", "0:V?",
		"-map", "0:a?",
		"-c", "copy",
		"-f", "hls",
		"-hls_time", strconv.Itoa(LiveSegmentSeconds),
		"-hls_playlist_type", "event",
		"-hls_list_size", "0",
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", segmentPattern(SegmentTS, outDir),
		filepath.Join(outDir, PlaylistName),
	}
}

// AssembleArgs is the ffmpeg argv that joins the segments of a recording,
// named in list in the concat demuxer's form, into one Matroska file without
// encoding anything; the timestamps run on across every gap.
func AssembleArgs(list, out string) []string {
	return []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "error",
		"-y",
		"-protocol_whitelist", "file,pipe",
		"-f", "concat",
		"-safe", "1",
		"-i", list,
		"-map", "0",
		"-c", "copy",
		"-f", "matroska",
		out,
	}
}

// LiveArgs is the ffmpeg argv of a relayed live channel: it reads MPEG-TS
// from its stdin (LiveInput), the only thing it may open, and writes an
// EVENT playlist of LiveSegmentSeconds .ts segments into outDir, audio as
// LiveAudio. video is VideoCopy, only for an h264 channel, or a VideoH264
// encode by encoder (ChooseEncoder's); facts are the probed head of the
// channel. It fails with ErrInvalidSpec for any other video, ErrUnknownFacts
// for a head without video, and as Args does for an encode it cannot drive.
func LiveArgs(video VideoSpec, facts scan.Facts, encoder capability.Encoder, outDir string) ([]string, error) {
	args, err := liveStreams(video, facts, encoder)
	if err != nil {
		return nil, err
	}

	return append(args,
		"-f", "hls",
		"-hls_time", strconv.Itoa(LiveSegmentSeconds),
		"-hls_playlist_type", "event",
		"-hls_list_size", "0",
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", segmentPattern(SegmentTS, outDir),
		filepath.Join(outDir, PlaylistName),
	), nil
}

// SegmentArgs is the ffmpeg argv that turns one recorded MPEG-TS segment, read
// from its stdin, into one a browser plays, written to its stdout: video and
// audio as LiveArgs makes them, the source's timestamps kept, so converted
// segments play on from one another as the recorded ones would. It fails as
// LiveArgs does.
func SegmentArgs(video VideoSpec, facts scan.Facts, encoder capability.Encoder) ([]string, error) {
	args, err := liveStreams(video, facts, encoder)
	if err != nil {
		return nil, err
	}

	return append(args, "-copyts", "-muxdelay", "0", "-muxpreload", "0", "-f", "mpegts", "pipe:1"), nil
}

// liveStreams is the argv of a live run up to its output: the stdin input and
// the two streams as a browser plays them.
func liveStreams(video VideoSpec, facts scan.Facts, encoder capability.Encoder) ([]string, error) {
	// 1. Refuse what a browser could not play before building anything.
	if facts.VideoCodec == "" {
		return nil, fmt.Errorf("%w: no video stream", ErrUnknownFacts)
	}

	if err := video.validate(); err != nil {
		return nil, err
	}

	device := []string{}
	output := []string{
		"-c:v", "copy",
	}

	switch video.Codec {
	case VideoCopy:
		if facts.VideoCodec != string(VideoH264) {
			return nil, fmt.Errorf("%w: copy of %q video", ErrInvalidSpec, facts.VideoCodec)
		}
	case VideoH264:
		var err error

		device, output, err = encodeArgs(video, facts, encoder, LiveSegmentSeconds)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: live video %q", ErrInvalidSpec, video.Codec)
	}

	// 2. Input: stdin alone, read as MPEG-TS, so no probe of the bytes can
	// steer ffmpeg to another demuxer or protocol.
	args := []string{
		"-hide_banner",
		"-nostdin",
		"-loglevel", "error",
		"-y",
	}
	args = append(args, device...)
	args = append(args,
		"-protocol_whitelist", "pipe",
		"-f", "mpegts",
		"-i", LiveInput,
		"-map", "0:V:0",
		"-map", "0:a:0?",
	)

	// 3. Streams.
	args = append(args, output...)

	return append(args, audioArgs(LiveAudio)...), nil
}

func (s Spec) validate() error {
	switch s.Mode {
	case ModeDirect:
		return fmt.Errorf("%w: direct play runs no ffmpeg", ErrInvalidSpec)
	case ModeRemux:
		if s.Video.Codec != VideoCopy {
			return fmt.Errorf("%w: remux with video %q", ErrInvalidSpec, s.Video.Codec)
		}
	case ModeTranscode:
		if s.Video.Codec != VideoH264 && s.Video.Codec != VideoHEVC {
			return fmt.Errorf("%w: transcode to video %q", ErrInvalidSpec, s.Video.Codec)
		}
	default:
		return fmt.Errorf("%w: mode %q", ErrInvalidSpec, s.Mode)
	}

	if s.Segment != SegmentTS && s.Segment != SegmentFMP4 {
		return fmt.Errorf("%w: segment %q", ErrInvalidSpec, s.Segment)
	}

	if err := s.Video.validate(); err != nil {
		return err
	}

	return s.Audio.validate()
}

func (v VideoSpec) validate() error {
	if v.Codec == VideoCopy {
		if v.Height != 0 || v.Kbps != 0 {
			return fmt.Errorf("%w: copied video with height %d, %d kbps", ErrInvalidSpec, v.Height, v.Kbps)
		}

		return nil
	}

	if v.Height <= 0 || v.Kbps <= 0 {
		return fmt.Errorf("%w: video height %d, %d kbps", ErrInvalidSpec, v.Height, v.Kbps)
	}

	return nil
}

func (a AudioSpec) validate() error {
	switch a.Codec {
	case AudioCopy:
		return nil
	case AudioAAC:
		if a.Channels < 1 || a.Channels > 8 || a.Kbps <= 0 {
			return fmt.Errorf("%w: aac with %d channels, %d kbps", ErrInvalidSpec, a.Channels, a.Kbps)
		}

		return nil
	default:
		return fmt.Errorf("%w: audio %q", ErrInvalidSpec, a.Codec)
	}
}

// encodeArgs gives the device options that precede the input and the video
// output options for one encode cut every segmentSeconds.
func encodeArgs(
	video VideoSpec,
	facts scan.Facts,
	encoder capability.Encoder,
	segmentSeconds int,
) ([]string, []string, error) {
	if encoder.Codec != string(video.Codec) {
		return nil, nil, fmt.Errorf("%w: encoder %s for %s", ErrInvalidSpec, encoder.Name, video.Codec)
	}

	fam, ok := familyOf(encoder.Name)
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s", ErrNoEncoder, encoder.Name)
	}

	hdr := encodeRange(video, facts)
	if hdr != scan.RangeSDR && fam == familyV4L2M2M {
		return nil, nil, fmt.Errorf("%w: %s has no Main10 for %s", ErrNoEncoder, encoder.Name, hdr)
	}

	scale, err := scaleFilter(fam, video.Height, facts)
	if err != nil {
		return nil, nil, err
	}

	keyframes, err := keyframeArgs(fam, facts.FrameRate, segmentSeconds)
	if err != nil {
		return nil, nil, err
	}

	device, upload := deviceSetup(fam, hdr != scan.RangeSDR)
	bitrate := strconv.Itoa(video.Kbps) + "k"

	args := []string{
		"-c:v", encoder.Name,
	}

	if fam == familyX264 {
		args = append(args, "-preset", "veryfast")
	}

	if hdr != scan.RangeSDR {
		args = append(args, "-profile:v", "main10")
	}

	args = append(args,
		"-vf", scale+","+upload,
		"-b:v", bitrate,
	)

	// VideoToolbox stalls under a maxrate or bufsize cap.
	if fam != familyVideoToolbox {
		args = append(args,
			"-maxrate", bitrate,
			"-bufsize", strconv.Itoa(video.Kbps*2)+"k",
		)
	}

	args = append(args, colorArgs(hdr)...)

	return device, append(args, keyframes...), nil
}

// encodeRange is the range an encode keeps: an hevc target of an HDR10 or
// HLG source is encoded Main10 with the source's BT.2020 colour; anything
// else leaves as SDR, since there is no tone mapping yet.
func encodeRange(video VideoSpec, facts scan.Facts) scan.VideoRange {
	if video.Codec == VideoHEVC && (facts.VideoRange == scan.RangeHDR10 || facts.VideoRange == scan.RangeHLG) {
		return facts.VideoRange
	}

	return scan.RangeSDR
}

// outputRange is the range of the video leaving ffmpeg: a copy keeps the
// source's.
func outputRange(video VideoSpec, facts scan.Facts) scan.VideoRange {
	if video.Codec == VideoCopy {
		return facts.VideoRange
	}

	return encodeRange(video, facts)
}

// colorArgs tag the encode's colour, so a player never guesses: BT.2020 with
// the HDR transfer, else BT.709.
func colorArgs(hdr scan.VideoRange) []string {
	switch hdr {
	case scan.RangeHDR10:
		return []string{
			"-color_primaries", "bt2020",
			"-color_trc", "smpte2084",
			"-colorspace", "bt2020nc",
		}
	case scan.RangeHLG:
		return []string{
			"-color_primaries", "bt2020",
			"-color_trc", "arib-std-b67",
			"-colorspace", "bt2020nc",
		}
	default:
		return []string{
			"-color_primaries", "bt709",
			"-color_trc", "bt709",
			"-colorspace", "bt709",
		}
	}
}

// deviceSetup gives the hardware device options and the filter that ends the
// -vf chain: 4:2:0 at 8 bits, or at 10 bits (P010) for a Main10 encode.
func deviceSetup(fam family, tenBit bool) ([]string, string) {
	format := "nv12"
	if tenBit {
		format = "p010le"
	}

	switch fam {
	case familyVAAPI:
		return []string{
			"-vaapi_device", "/dev/dri/renderD128",
		}, "format=" + format + ",hwupload"
	case familyQSV:
		return []string{
			"-init_hw_device", "qsv=hw",
			"-filter_hw_device", "hw",
		}, "format=" + format + ",hwupload=extra_hw_frames=64,format=qsv"
	default:
		if !tenBit {
			format = "yuv420p"
		}

		return []string{}, "format=" + format
	}
}

// scaleFilter scales to the target height, never above the source, keeping
// the aspect. v4l2m2m needs a width that is a multiple of 64, so it is
// computed from the source size rather than left to scale's -2.
func scaleFilter(fam family, target int, facts scan.Facts) (string, error) {
	height := target
	if facts.Height > 0 {
		height = min(height, facts.Height)
	}

	// 4:2:0 needs even dimensions.
	height = max(height&^1, 2)

	if fam != familyV4L2M2M {
		return "scale=-2:" + strconv.Itoa(height), nil
	}

	if facts.Width <= 0 || facts.Height <= 0 {
		return "", fmt.Errorf("%w: v4l2m2m needs the source size", ErrUnknownFacts)
	}

	width := float64(facts.Width) * float64(height) / float64(facts.Height)
	width = max(math.Round(width/64)*64, 64)

	return "scale=" + strconv.Itoa(int(width)) + ":" + strconv.Itoa(height), nil
}

// keyframeArgs puts a keyframe at every segment boundary, a segment being
// segmentSeconds long. Every family but v4l2m2m honours forced keyframes on
// the time grid; with -copyts, t counts from the first encoded frame
// (ffmpeg_enc.c ref_pts), so the grid needs no seek offset. The fixed-GOP
// families also take -g of one segment, rounded up, as an upper bound, which
// needs the frame rate; v4l2m2m has only that GOP, so a frame rate that is
// not a whole multiple drifts there.
func keyframeArgs(fam family, frameRate float64, segmentSeconds int) ([]string, error) {
	forced := []string{
		"-force_key_frames", "expr:gte(t,n_forced*" + strconv.Itoa(segmentSeconds) + ")",
	}

	if fam == familyX264 || fam == familyVAAPI {
		return append(forced, "-sc_threshold", "0"), nil
	}

	if frameRate <= 0 {
		return nil, fmt.Errorf("%w: a fixed GOP needs the frame rate", ErrUnknownFacts)
	}

	gop := strconv.Itoa(int(math.Ceil(frameRate*float64(segmentSeconds) - 1e-9)))

	switch fam {
	case familyV4L2M2M:
		return []string{
			"-g", gop,
			"-keyint_min", gop,
		}, nil
	case familyNVENC:
		return append(forced, "-forced-idr", "1", "-g", gop), nil
	default:
		return append(forced, "-g", gop), nil
	}
}

func audioArgs(audio AudioSpec) []string {
	if audio.Codec == AudioCopy {
		return []string{
			"-c:a", "copy",
		}
	}

	return []string{
		"-c:a", "aac",
		"-ac", strconv.Itoa(audio.Channels),
		"-b:a", strconv.Itoa(audio.Kbps) + "k",
	}
}

// hlsArgs is the output of an encode: the HLS muxer cuts at the first
// keyframe past every SegmentSeconds, which is where the encoder forced one.
func hlsArgs(segment Segment, startSegment int, outDir string) []string {
	segmentType := "mpegts"
	if segment == SegmentFMP4 {
		segmentType = "fmp4"
	}

	args := []string{
		"-f", "hls",
		"-hls_time", strconv.Itoa(SegmentSeconds),
		"-hls_playlist_type", "vod",
		"-hls_list_size", "0",
		"-hls_segment_type", segmentType,
	}

	if segment == SegmentFMP4 {
		args = append(args, "-hls_fmp4_init_filename", InitName)
	}

	if startSegment > 0 {
		args = append(args, "-start_number", strconv.Itoa(startSegment))
	}

	return append(args,
		"-hls_segment_filename", segmentPattern(segment, outDir),
		filepath.Join(outDir, PlaylistName),
	)
}

// segmentArgs is the output of a remux: the segment muxer cuts at exactly
// the timeline's keyframes, which the HLS muxer cannot be told. Its cut times
// count from the run's first video packet, the keyframe the run opened on,
// and a cut takes the first keyframe within a millisecond of its time.
func segmentArgs(segment Segment, timeline Timeline, startSegment int, outDir string) []string {
	args := []string{
		"-f", "segment",
	}

	if segment == SegmentFMP4 {
		args = append(args,
			"-segment_format", "mp4",
			"-segment_format_options", fragmentFlags,
			"-individual_header_trailer", "0",
			"-segment_header_filename", filepath.Join(outDir, InitName),
		)
	} else {
		// Each segment gets its own muxer, which would otherwise shift the
		// first one's timestamps by the audio's negative start.
		args = append(args,
			"-segment_format", "mpegts",
			"-segment_format_options", "avoid_negative_ts=disabled",
		)
	}

	opening := timeline.Starts[startSegment]
	cuts := []string{}

	for _, at := range timeline.Starts[startSegment+1:] {
		cuts = append(cuts, seconds(at-opening))
	}

	if len(cuts) > 0 {
		args = append(args,
			"-segment_times", strings.Join(cuts, ","),
			"-segment_time_delta", seconds(seekLead),
		)
	}

	return append(args,
		"-segment_start_number", strconv.Itoa(startSegment),
		segmentPattern(segment, outDir),
	)
}

// segmentPattern is the printf template of the segment files, a % in the
// directory doubled to stay literal.
func segmentPattern(segment Segment, outDir string) string {
	return filepath.Join(strings.ReplaceAll(outDir, "%", "%%"), "%d"+segmentExtension(segment))
}

// seconds formats a time for ffmpeg to the microsecond, without trailing
// zeros.
func seconds(at float64) string {
	return strconv.FormatFloat(math.Round(at*1e6)/1e6, 'f', -1, 64)
}

// outputCodec is the codec the video stream leaves ffmpeg in.
func outputCodec(video VideoSpec, facts scan.Facts) string {
	if video.Codec == VideoCopy {
		return facts.VideoCodec
	}

	return string(video.Codec)
}

func hasAudioStream(facts scan.Facts, index int) bool {
	return slices.ContainsFunc(facts.AudioStreams, func(stream scan.AudioStream) bool {
		return stream.Index == index
	})
}

func hasTextSubtitle(facts scan.Facts, index int) bool {
	return slices.ContainsFunc(facts.SubtitleStreams, func(stream scan.SubtitleStream) bool {
		return stream.Index == index && slices.Contains(textSubtitleCodecs, stream.Codec)
	})
}

package send_service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// WhatsApp only plays MP4. An iPhone records .mov (HEVC by default), Android and browsers may give the others.
var convertibleVideo = map[string]bool{
	"video/quicktime":  true,
	"video/x-m4v":      true,
	"video/3gpp":       true,
	"video/webm":       true,
	"video/x-matroska": true,
}

const (
	// The caller waits for the send, so the wait for a turn and the conversion share this limit.
	videoConvertTimeout = 75 * time.Second
	// The longest side after a re-encode, about what WhatsApp itself sends.
	videoMaxSide = 1280
	// For the decoder and the encoder each: every thread holds frames, and a 4K video must fit in the container's memory.
	videoThreads = "2"
)

// One conversion at a time: the host also runs the database.
var videoConvertSlot = make(chan struct{}, 1)

var errVideoTooLong = errors.New("the video took too long to convert to MP4: send a shorter one or an MP4 file")

type videoStream struct {
	Codec  string `json:"codec_name"`
	Pixels string `json:"pix_fmt"`
}

// convertVideoToMP4 turns a video into an MP4 that phones play (H.264 and AAC). A video that is already H.264 only
// changes container, which takes no time and loses no quality. The metadata is dropped: a phone writes the GPS position there.
func convertVideoToMP4(parent context.Context, input []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, videoConvertTimeout)
	defer cancel()

	select {
	case videoConvertSlot <- struct{}{}:
		defer func() { <-videoConvertSlot }()
	case <-ctx.Done():
		return nil, errVideoTooLong
	}

	// Files, not pipes: a .mov keeps its index at the end, and a fast-start MP4 is written in two passes.
	dir, err := os.MkdirTemp("", "video-convert-")
	if err != nil {
		return nil, fmt.Errorf("video conversion: %w", err)
	}
	defer os.RemoveAll(dir)
	source, target := filepath.Join(dir, "in"), filepath.Join(dir, "out.mp4")
	if err := os.WriteFile(source, input, 0o600); err != nil {
		return nil, fmt.Errorf("video conversion: %w", err)
	}

	stream, err := probeVideo(ctx, source)
	if err != nil {
		return nil, err
	}

	args := []string{"-nostdin", "-v", "error", "-protocol_whitelist", "file", "-threads", videoThreads, "-i", source, "-map", "0:v:0", "-map", "0:a:0?", "-map_metadata", "-1", "-map_chapters", "-1"}
	if stream.Codec == "h264" && (stream.Pixels == "yuv420p" || stream.Pixels == "yuvj420p") {
		args = append(args, "-c:v", "copy")
	} else {
		scale := fmt.Sprintf("scale='if(gte(iw,ih),min(%[1]d,iw),-2)':'if(gte(iw,ih),-2,min(%[1]d,ih))',scale=trunc(iw/2)*2:trunc(ih/2)*2", videoMaxSide)
		args = append(args, "-c:v", "libx264", "-threads", videoThreads, "-preset", "veryfast", "-crf", "24", "-pix_fmt", "yuv420p", "-vf", scale)
	}
	args = append(args, "-c:a", "aac", "-b:a", "128k", "-ac", "2", "-movflags", "+faststart", "-f", "mp4", target)

	if _, err := runMedia(ctx, "ffmpeg", args...); err != nil {
		return nil, err
	}
	output, err := os.ReadFile(target)
	if err != nil {
		return nil, fmt.Errorf("video conversion: %w", err)
	}
	return output, nil
}

func probeVideo(ctx context.Context, path string) (videoStream, error) {
	out, err := runMedia(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-select_streams", "v:0", "-show_entries", "stream=codec_name,pix_fmt", "-of", "json", path)
	if err != nil {
		return videoStream{}, err
	}
	var probed struct {
		Streams []videoStream `json:"streams"`
	}
	if err := json.Unmarshal(out, &probed); err != nil {
		return videoStream{}, fmt.Errorf("video conversion: %w", err)
	}
	if len(probed.Streams) == 0 {
		return videoStream{}, errors.New("the file has no video to convert")
	}
	return probed.Streams[0], nil
}

func runMedia(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, errVideoTooLong
		}
		return nil, fmt.Errorf("the video could not be converted to MP4: %w: %s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	return stdout.Bytes(), nil
}

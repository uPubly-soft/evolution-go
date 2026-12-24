package send_service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabriel-vasile/mimetype"
)

func requireFFmpeg(t *testing.T) {
	t.Helper()
	for _, name := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Skipf("%s is not installed", name)
		}
	}
}

// makeVideo records a one-second test pattern; args are the output options.
func makeVideo(t *testing.T, name, size string, sound bool, args ...string) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	full := []string{"-v", "error", "-f", "lavfi", "-i", "testsrc=size=" + size + ":rate=30:duration=1"}
	if sound {
		full = append(full, "-f", "lavfi", "-i", "sine=duration=1")
	}
	full = append(append(full, args...), path)
	if out, err := exec.Command("ffmpeg", full...).CombinedOutput(); err != nil {
		t.Skipf("this ffmpeg cannot make the sample: %v %s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type probe struct {
	Streams []struct {
		Type   string `json:"codec_type"`
		Codec  string `json:"codec_name"`
		Pixels string `json:"pix_fmt"`
		Width  int    `json:"width"`
		Height int    `json:"height"`
	} `json:"streams"`
	Format struct {
		Tags map[string]string `json:"tags"`
	} `json:"format"`
}

func inspect(t *testing.T, data []byte) probe {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-show_streams", "-show_format", "-of", "json", path).Output()
	if err != nil {
		t.Fatalf("the result is not a readable video: %v", err)
	}
	var p probe
	if err := json.Unmarshal(out, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestConvertVideoToMP4(t *testing.T) {
	requireFFmpeg(t)
	cases := []struct {
		label, name, size, mime string
		sound                   bool
		args                    []string
		width, height           int
	}{
		{"iPhone HEVC 10 bits", "a.mov", "1920x1080", "video/quicktime", true, []string{"-c:v", "libx265", "-pix_fmt", "yuv420p10le", "-tag:v", "hvc1", "-c:a", "aac"}, 1280, 720},
		{"portrait", "a.mov", "1080x1920", "video/quicktime", true, []string{"-c:v", "libx265", "-pix_fmt", "yuv420p", "-c:a", "aac"}, 720, 1280},
		{"H.264 keeps its size", "a.mov", "1920x1080", "video/quicktime", true, []string{"-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac"}, 1920, 1080},
		{"no sound", "a.mov", "320x240", "video/quicktime", false, []string{"-c:v", "libx264", "-pix_fmt", "yuv420p"}, 320, 240},
		{"odd size", "a.webm", "321x241", "video/webm", false, []string{"-c:v", "libvpx-vp9", "-pix_fmt", "yuv420p"}, 320, 242},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			source := makeVideo(t, c.name, c.size, c.sound, c.args...)
			if got := mimetype.Detect(source).String(); got != c.mime || !convertibleVideo[got] {
				t.Fatalf("the sample is seen as %q, which must be converted", got)
			}
			out, err := convertVideoToMP4(context.Background(), source)
			if err != nil {
				t.Fatal(err)
			}
			if got := mimetype.Detect(out).String(); got != "video/mp4" {
				t.Fatalf("expected video/mp4, got %q", got)
			}
			p := inspect(t, out)
			v := p.Streams[0]
			if v.Codec != "h264" || v.Pixels != "yuv420p" || v.Width != c.width || v.Height != c.height {
				t.Fatalf("unexpected video: %+v", v)
			}
			if c.sound != (len(p.Streams) == 2) || (c.sound && p.Streams[1].Codec != "aac") {
				t.Fatalf("unexpected streams: %+v", p.Streams)
			}
		})
	}
}

func TestConvertVideoToMP4_DropsTheRecordingPlace(t *testing.T) {
	requireFFmpeg(t)
	const place = "-16.6869-049.2648/"
	source := makeVideo(t, "a.mov", "320x240", false, "-c:v", "libx264", "-pix_fmt", "yuv420p", "-movflags", "use_metadata_tags", "-metadata", "com.apple.quicktime.location.ISO6709="+place)
	if !strings.Contains(string(source), place) {
		t.Fatal("the sample must carry the place")
	}
	out, err := convertVideoToMP4(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), place) {
		t.Fatal("the customer would receive where the video was recorded")
	}
}

func TestConvertVideoToMP4_Refusals(t *testing.T) {
	requireFFmpeg(t)
	if _, err := convertVideoToMP4(context.Background(), []byte("not a video")); err == nil {
		t.Fatal("a broken file must be refused")
	}

	// Somebody else's conversion holds the only turn: the wait ends with the request, not never.
	videoConvertSlot <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := convertVideoToMP4(ctx, []byte("x"))
	<-videoConvertSlot
	if !errors.Is(err, errVideoTooLong) {
		t.Fatalf("expected the time limit, got %v", err)
	}
	// The turn was given back.
	if len(videoConvertSlot) != 0 {
		t.Fatal("the turn must be free again")
	}
}

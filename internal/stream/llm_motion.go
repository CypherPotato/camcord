package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"camcord/internal/iotimeout"
	"camcord/internal/llm"
	"camcord/internal/logger"
)

// Limit concurrent motion+LLM analysis to avoid competing too much with recording FFmpeg sessions.
var llmAnalysisSem = make(chan struct{}, 1)

type motionInterval struct {
	Start float64
	End   float64
}

func (cs *CameraStream) analyzeRecordingWithMotion(ctx context.Context, client *llm.Client, mp4Path string) ([]llm.Event, string, error) {
	return AnalyzeMP4WithMotion(ctx, cs.cfg.FFmpegPath, mp4Path, client, cs.log)
}

func AnalyzeMP4WithMotion(ctx context.Context, ffmpegPath, mp4Path string, client *llm.Client, log *logger.Logger) ([]llm.Event, string, error) {
	const (
		sceneThreshold  = 0.08
		preRollSeconds  = 15.0
		postRollSeconds = 30.0
		maxClips        = 6
		maxTotalSeconds = 90.0
		maxClipSize     = llm.MaxVideoBytes
	)

	times, err := detectMotionTimestamps(ctx, ffmpegPath, mp4Path, sceneThreshold)
	if err != nil {
		if log != nil {
			log.Warnf("llm", "Motion detection failed; skipping LLM for %s: %v", filepath.Base(mp4Path), err)
		}
		return []llm.Event{}, `{"events":[]}`, nil
	}

	intervals := buildMotionIntervals(times, preRollSeconds, postRollSeconds)
	intervals = limitMotionIntervals(intervals, maxClips, maxTotalSeconds)
	if len(intervals) == 0 {
		return []llm.Event{}, `{"events":[]}`, nil
	}

	var all []llm.Event
	for _, iv := range intervals {
		start := iv.Start
		dur := iv.End - iv.Start
		if dur <= 0.75 {
			continue
		}

		clipPath, cleanup, err := createTempFile("camcord-motion-*.mp4")
		if err != nil {
			continue
		}

		func() {
			defer cleanup()

			if err := extractMP4Clip(ctx, ffmpegPath, mp4Path, clipPath, start, dur); err != nil {
				if log != nil {
					log.Warnf("llm", "Motion clip extract failed: %v", err)
				}
				return
			}

			st, err := iotimeout.Do(ctx, 5*time.Second, "stat llm clip", func(context.Context) (os.FileInfo, error) {
				return os.Stat(clipPath)
			})
			if err != nil || st.Size() == 0 {
				return
			}
			if st.Size() > maxClipSize {
				if log != nil {
					log.Warnf("llm", "Skipping LLM clip (clip > 20MB): %s", filepath.Base(clipPath))
				}
				return
			}

			res, raw, err := client.AnalyzeVideoMP4(ctx, clipPath)
			if err != nil {
				if log != nil {
					if raw != "" {
						log.Warnf("llm", "LLM raw: %s", truncateLog(raw, 2000))
					}
					log.Warnf("llm", "LLM clip analysis failed (%s): %v", filepath.Base(clipPath), err)
				}
				return
			}

			for i := range res.Events {
				if res.Events[i].TimeSeconds < 0 {
					res.Events[i].TimeSeconds = 0
				}
				res.Events[i].TimeSeconds = res.Events[i].TimeSeconds + start
			}
			all = append(all, res.Events...)
		}()
	}

	all = normalizeAndDedupeEvents(all)
	return all, normalizeAnalysisJSON(all), nil
}

func detectMotionTimestamps(ctx context.Context, ffmpegPath, mp4Path string, sceneThreshold float64) ([]float64, error) {
	if sceneThreshold <= 0 {
		sceneThreshold = 0.08
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	vf := fmt.Sprintf("scale=160:-1:flags=fast_bilinear,format=gray,select='gt(scene,%.3f)',showinfo", sceneThreshold)
	args := []string{
		"-hide_banner",
		"-loglevel", "info",
		"-threads", "1",
		"-skip_frame", "nokey",
		"-i", mp4Path,
		"-an",
		"-vf", vf,
		"-f", "null",
		"-",
	}

	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	out, err := cmd.CombinedOutput()
	pts := parsePTSFromShowinfo(out)
	if len(pts) > 0 {
		return pts, nil
	}
	if err == nil {
		return nil, nil
	}

	// Fallback in case skip_frame is not supported by this ffmpeg build.
	args2 := []string{
		"-hide_banner",
		"-loglevel", "info",
		"-threads", "1",
		"-i", mp4Path,
		"-an",
		"-vf", "fps=0.2," + vf,
		"-f", "null",
		"-",
	}
	cmd2 := exec.CommandContext(ctx, ffmpegPath, args2...)
	out2, err2 := cmd2.CombinedOutput()
	pts2 := parsePTSFromShowinfo(out2)
	if len(pts2) > 0 {
		return pts2, nil
	}
	if err2 != nil {
		return nil, fmt.Errorf("motion detect failed: %s", truncateLog(string(out2), 500))
	}
	return nil, nil
}

var reShowinfoPTS = regexp.MustCompile(`pts_time:([0-9]+(?:\.[0-9]+)?)`)

func parsePTSFromShowinfo(out []byte) []float64 {
	matches := reShowinfoPTS.FindAllSubmatch(out, -1)
	if len(matches) == 0 {
		return nil
	}

	pts := make([]float64, 0, len(matches))
	seen := map[int]struct{}{}
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(string(m[1]), 64)
		if err != nil || v < 0 {
			continue
		}
		key := int(math.Round(v * 2))
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		pts = append(pts, v)
	}
	sort.Float64s(pts)
	return pts
}

func buildMotionIntervals(times []float64, pre, post float64) []motionInterval {
	if len(times) == 0 {
		return nil
	}
	if pre < 0 {
		pre = 0
	}
	if post < 0 {
		post = 0
	}

	intervals := make([]motionInterval, 0, len(times))
	for _, t := range times {
		start := t - pre
		if start < 0 {
			start = 0
		}
		end := t + post
		if end <= start {
			continue
		}
		intervals = append(intervals, motionInterval{Start: start, End: end})
	}
	return mergeIntervals(intervals)
}

func mergeIntervals(in []motionInterval) []motionInterval {
	if len(in) == 0 {
		return nil
	}
	sort.Slice(in, func(i, j int) bool { return in[i].Start < in[j].Start })

	out := make([]motionInterval, 0, len(in))
	cur := in[0]
	for i := 1; i < len(in); i++ {
		n := in[i]
		if n.Start <= cur.End {
			if n.End > cur.End {
				cur.End = n.End
			}
			continue
		}
		out = append(out, cur)
		cur = n
	}
	out = append(out, cur)
	return out
}

func limitMotionIntervals(in []motionInterval, maxClips int, maxTotalSeconds float64) []motionInterval {
	if len(in) == 0 {
		return nil
	}
	if maxClips <= 0 {
		maxClips = 1
	}
	if maxTotalSeconds <= 0 {
		maxTotalSeconds = 60
	}

	out := make([]motionInterval, 0, len(in))
	var total float64
	for _, iv := range in {
		if len(out) >= maxClips {
			break
		}
		d := iv.End - iv.Start
		if d <= 0 {
			continue
		}
		if total+d > maxTotalSeconds {
			remain := maxTotalSeconds - total
			if remain <= 1 {
				break
			}
			iv.End = iv.Start + remain
			d = remain
		}
		total += d
		out = append(out, iv)
	}
	return out
}

func extractMP4Clip(ctx context.Context, ffmpegPath, inputPath, outPath string, startSeconds, durationSeconds float64) error {
	if durationSeconds <= 0 {
		return fmt.Errorf("invalid duration")
	}
	if startSeconds < 0 {
		startSeconds = 0
	}

	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-threads", "1",
		"-ss", fmt.Sprintf("%.3f", startSeconds),
		"-i", inputPath,
		"-t", fmt.Sprintf("%.3f", durationSeconds),
		"-an",
		"-c", "copy",
		"-movflags", "+faststart",
		"-y",
		outPath,
	}

	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return fmt.Errorf("ffmpeg clip: %s", msg)
	}
	return nil
}

func createTempFile(pattern string) (string, func(), error) {
	f, err := iotimeout.Do(context.Background(), 5*time.Second, "create temp file", func(context.Context) (*os.File, error) {
		return os.CreateTemp("", pattern)
	})
	if err != nil {
		return "", func() {}, err
	}
	path := f.Name()
	_ = f.Close()
	cleanup := func() {
		_ = iotimeout.DoVoid(context.Background(), 5*time.Second, "remove temp file", func(context.Context) error {
			return os.Remove(path)
		})
	}
	return path, cleanup, nil
}

func normalizeAndDedupeEvents(events []llm.Event) []llm.Event {
	if len(events) == 0 {
		return []llm.Event{}
	}

	filtered := make([]llm.Event, 0, len(events))
	for _, e := range events {
		e.Type = strings.TrimSpace(e.Type)
		e.Summary = strings.TrimSpace(e.Summary)
		e.Why = strings.TrimSpace(e.Why)
		if e.TimeSeconds < 0 {
			e.TimeSeconds = 0
		}
		if e.Confidence < 0 {
			e.Confidence = 0
		}
		filtered = append(filtered, e)
	}

	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].TimeSeconds == filtered[j].TimeSeconds {
			return filtered[i].Type < filtered[j].Type
		}
		return filtered[i].TimeSeconds < filtered[j].TimeSeconds
	})

	const window = 4.0
	out := make([]llm.Event, 0, len(filtered))
	for _, e := range filtered {
		if len(out) == 0 {
			out = append(out, e)
			continue
		}
		last := out[len(out)-1]
		if e.Type == last.Type && e.Summary == last.Summary && math.Abs(e.TimeSeconds-last.TimeSeconds) <= window {
			if e.Confidence > last.Confidence {
				out[len(out)-1] = e
			}
			continue
		}
		out = append(out, e)
	}

	return out
}

func normalizeAnalysisJSON(events []llm.Event) string {
	payload := struct {
		Events []llm.Event `json:"events"`
	}{Events: events}
	b, err := json.Marshal(payload)
	if err != nil {
		return `{"events":[]}`
	}
	return string(b)
}

func truncateLog(s string, max int) string {
	s = strings.TrimSpace(s)
	if max <= 0 {
		max = 2000
	}
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

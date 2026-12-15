package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"log/slog"
	"net"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gowvp/owl/internal/bgproc"
	"github.com/gowvp/owl/internal/core/bz"
	"github.com/gowvp/owl/internal/core/ipc"
	"github.com/gowvp/owl/internal/core/sms"
	"github.com/gowvp/owl/pkg/gbs"
)

// audioApp 是国标原始 PS 流的可听副本。视频原样复制，G.711 转成 AAC，
// 浏览器和桌面播放器都能直接出声。原始 rtp 流继续负责录像。
const audioApp = "owl_audio"

const audioKeyParam = "owl_audio_key"

type audioJob struct {
	id     uint64
	cancel context.CancelFunc
}

type audioBridge struct {
	mu   sync.Mutex
	seq  uint64
	key  string
	jobs map[string]audioJob
}

func newAudioBridge() *audioBridge {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		buf = []byte(time.Now().Format(time.RFC3339Nano))
	}
	return &audioBridge{key: hex.EncodeToString(buf), jobs: map[string]audioJob{}}
}

func (w WebHookAPI) ensureAudioBridge(ctx context.Context, stream string) {
	if w.audio == nil || !validMediaToken(stream) {
		return
	}
	if !gbs.IsPlaybackStream(stream) && !bz.IsGB28181(stream) {
		return
	}
	w.audio.mu.Lock()
	if _, ok := w.audio.jobs[stream]; ok {
		w.audio.mu.Unlock()
		return
	}
	jobCtx, cancel := context.WithCancel(context.Background())
	w.audio.seq++
	jobID := w.audio.seq
	w.audio.jobs[stream] = audioJob{id: jobID, cancel: cancel}
	key := w.audio.key
	w.audio.mu.Unlock()

	if !gbs.IsPlaybackStream(stream) {
		if protocol := w.protocols[ipc.TypeGB28181]; protocol != nil {
			if err := protocol.OnStreamNotFound(ctx, "rtp", stream); err != nil {
				slog.Warn("启动国标原始流失败", "stream", stream, "err", err)
			}
		}
	}
	go w.runAudioBridge(jobCtx, stream, key, jobID)
}

func (w WebHookAPI) stopAudioBridge(stream string) {
	if w.audio == nil || stream == "" {
		return
	}
	w.audio.mu.Lock()
	job, ok := w.audio.jobs[stream]
	if ok {
		delete(w.audio.jobs, stream)
	}
	w.audio.mu.Unlock()
	if ok {
		job.cancel()
	}
}

func (w WebHookAPI) finishAudioJob(stream string, id uint64) {
	if w.audio == nil {
		return
	}
	w.audio.mu.Lock()
	job, ok := w.audio.jobs[stream]
	if ok && job.id == id {
		delete(w.audio.jobs, stream)
	} else {
		ok = false
	}
	w.audio.mu.Unlock()
	if ok {
		job.cancel()
	}
}

func (w WebHookAPI) allowAudioPublish(params string) bool {
	if w.audio == nil {
		return false
	}
	values, err := url.ParseQuery(strings.TrimPrefix(params, "?"))
	if err != nil {
		return false
	}
	key := values.Get(audioKeyParam)
	return len(key) == len(w.audio.key) && subtle.ConstantTimeCompare([]byte(key), []byte(w.audio.key)) == 1
}

func (w WebHookAPI) runAudioBridge(ctx context.Context, stream, key string, id uint64) {
	defer w.finishAudioJob(stream, id)
	ms, err := w.smsCore.GetMediaServer(ctx, sms.DefaultMediaServerID)
	if err != nil || ms.Ports.RTSP == 0 {
		slog.Warn("音频转码找不到流媒体节点", "stream", stream, "err", err)
		return
	}
	bin := "ffmpeg"
	if w.conf != nil {
		if path := strings.TrimSpace(w.conf.MediaSnapshot().PreviewFFmpeg); path != "" {
			bin = path
		}
	}
	host := net.JoinHostPort(ms.IP, strconv.Itoa(ms.Ports.RTSP))
	source := "rtsp://" + host + "/rtp/" + stream
	destURL := url.URL{Scheme: "rtsp", Host: host, Path: "/" + audioApp + "/" + stream, RawQuery: url.Values{audioKeyParam: {key}}.Encode()}
	failures := 0
	for ctx.Err() == nil {
		started := time.Now()
		cmd := bgproc.CommandContext(ctx, bin,
			"-nostdin", "-hide_banner", "-loglevel", "error",
			"-rtsp_transport", "tcp", "-i", source,
			"-map", "0:v:0", "-map", "0:a:0?",
			"-c:v", "copy",
			"-c:a", "aac", "-ar", "8000", "-ac", "1", "-b:a", "64k",
			"-f", "rtsp", "-rtsp_transport", "tcp", destURL.String(),
		)
		_ = cmd.Run()
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) < 3*time.Second {
			failures++
			if failures >= 15 {
				slog.Warn("音频转码未能连上原始流", "stream", stream)
				return
			}
		} else {
			failures = 0
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func gbPlayApp(ms *sms.MediaServer, ffmpegPath string) string {
	if ms == nil || (ms.Type != "" && ms.Type != sms.ProtocolZLMediaKit) {
		return "rtp"
	}
	if !ffmpegAvailable(ffmpegPath) {
		return "rtp"
	}
	return audioApp
}

func ffmpegAvailable(path string) bool {
	if strings.TrimSpace(path) == "" {
		path = "ffmpeg"
	}
	_, err := exec.LookPath(path)
	return err == nil
}

func validMediaToken(stream string) bool {
	if stream == "" || len(stream) > 128 {
		return false
	}
	for _, r := range stream {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-' {
			return false
		}
	}
	return true
}

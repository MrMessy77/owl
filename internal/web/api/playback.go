package api

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gowvp/owl/internal/core/bz"
	"github.com/gowvp/owl/internal/core/ipc"
	"github.com/gowvp/owl/internal/core/sms"
	"github.com/gowvp/owl/pkg/gbs"
	"github.com/ixugo/goddd/pkg/reason"
	"github.com/ixugo/goddd/pkg/web"
)

type recordQueryInput struct {
	ID    string `uri:"id" binding:"required"`
	Start int64  `form:"start"`
	End   int64  `form:"end"`
}

type playbackInput struct {
	ID     string `uri:"id" binding:"required"`
	Start  int64  `json:"start"`
	End    int64  `json:"end"`
	Stream string `json:"stream"`
}

func normalizeUnix(v int64) int64 {
	if v > 1_000_000_000_000 {
		return v / 1000
	}
	return v
}

func (a IPCAPI) queryRecords(c *gin.Context, in *recordQueryInput) (any, error) {
	ch, dev, err := a.gbChannel(c, in.ID)
	if err != nil {
		return nil, err
	}
	start := time.Unix(normalizeUnix(in.Start), 0)
	end := time.Unix(normalizeUnix(in.End), 0)
	if !end.After(start) {
		return nil, reason.ErrBadRequest.WithMsg("结束时间必须晚于开始时间")
	}
	if end.Sub(start) > 31*24*time.Hour {
		return nil, reason.ErrBadRequest.WithMsg("单次查询不能超过 31 天")
	}
	items, err := a.uc.SipServer.QueryRecords(c.Request.Context(), dev.DeviceID, ch.ChannelID, start, end)
	if err != nil {
		return nil, playbackErr(err)
	}
	return gin.H{"items": items, "total": len(items)}, nil
}

func (a IPCAPI) playback(c *gin.Context, in *playbackInput) (*playOutput, error) {
	if a.uc.Conf.MediaSnapshot().SDPIP == "127.0.0.1" {
		return nil, reason.ErrUsedLogic.WithMsg("请先配置流媒体 SDP 收流地址")
	}
	ch, dev, err := a.gbChannel(c, in.ID)
	if err != nil {
		return nil, err
	}
	start := time.Unix(normalizeUnix(in.Start), 0)
	end := time.Unix(normalizeUnix(in.End), 0)
	if !end.After(start) {
		return nil, reason.ErrBadRequest.WithMsg("结束时间必须晚于开始时间")
	}
	svr, err := a.uc.SMSAPI.smsCore.GetMediaServer(c.Request.Context(), sms.DefaultMediaServerID)
	if err != nil {
		return nil, err
	}
	if !a.uc.SMSAPI.smsCore.IsOnline(sms.DefaultMediaServerID) {
		return nil, reason.ErrNotFound.WithMsg("Oops! 流媒体服务离线或IP有误")
	}
	streamID, err := a.uc.SipServer.Playback(&gbs.PlaybackInput{
		Channel:    ch,
		SMS:        svr,
		StreamMode: dev.StreamMode,
		Start:      start,
		End:        end,
	})
	if err != nil {
		return nil, playbackErr(err)
	}
	return a.streamPlayOutput(c, svr, gbPlayApp(svr, a.uc.Conf.MediaSnapshot().PreviewFFmpeg), streamID)
}

func (a IPCAPI) stopPlayback(c *gin.Context, in *playbackInput) (gin.H, error) {
	ch, _, err := a.gbChannel(c, in.ID)
	if err != nil {
		return nil, err
	}
	streamID := in.Stream
	if streamID == "" {
		streamID = gbs.PlaybackStreamID(ch.ID)
	}
	if !gbs.IsPlaybackStream(streamID) {
		return nil, reason.ErrBadRequest.WithMsg("不是回放流")
	}
	a.uc.WebHookAPI.stopAudioBridge(streamID)
	if err := a.uc.SipServer.StopPlayback(c.Request.Context(), streamID); err != nil {
		return nil, playbackErr(err)
	}
	return gin.H{"msg": "ok"}, nil
}

func (a IPCAPI) gbChannel(c *gin.Context, channelID string) (*ipc.Channel, *ipc.Device, error) {
	if !bz.IsGB28181(channelID) {
		return nil, nil, reason.ErrBadRequest.WithMsg("仅国标通道支持设备录像回放")
	}
	ch, err := a.ipc.GetChannel(c.Request.Context(), channelID)
	if err != nil {
		return nil, nil, err
	}
	dev, err := a.ipc.GetDevice(c.Request.Context(), ch.DID)
	if err != nil {
		return nil, nil, err
	}
	if dev.GetType() != ipc.TypeGB28181 && !dev.IsGB28181() {
		return nil, nil, reason.ErrBadRequest.WithMsg("仅国标通道支持设备录像回放")
	}
	return ch, dev, nil
}

func playbackErr(err error) error {
	switch {
	case errors.Is(err, gbs.ErrDeviceOffline):
		return reason.ErrBadRequest.WithMsg("设备离线")
	case errors.Is(err, gbs.ErrChannelNotExist):
		return reason.ErrBadRequest.WithMsg("通道不存在，请等待设备注册或心跳后再试")
	default:
		return reason.ErrServer.WithMsg(err.Error())
	}
}

func (a IPCAPI) streamPlayOutput(c *gin.Context, svr *sms.MediaServer, app, streamID string) (*playOutput, error) {
	host := c.Request.Host
	if l := strings.Split(c.Request.Host, ":"); len(l) == 2 {
		host = l[0]
	}
	prefix := c.Request.Header.Get("X-Forwarded-Prefix")
	if prefix == "" {
		prefix = "http://" + host + ":" + strconv.Itoa(a.uc.Conf.Server.HTTP.Port)
	}
	if h := c.Request.Header.Get("X-Forwarded-Host"); h != "" {
		host = h
	}
	playToken, err := web.NewToken(
		map[string]any{"stream": streamID, "app": app},
		a.uc.Conf.Server.HTTP.JwtSecret+"_play",
		web.WithExpiresAt(time.Now().Add(42*time.Hour)),
	)
	if err != nil {
		return nil, reason.ErrServer.WithMsg("生成播放token失败")
	}
	item := a.uc.SMSAPI.smsCore.GetStreamLiveAddr(svr, prefix, host, app, streamID, playToken)
	return &playOutput{App: app, Stream: streamID, Items: []sms.StreamLiveAddr{item}}, nil
}

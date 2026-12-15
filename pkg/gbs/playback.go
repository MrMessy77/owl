package gbs

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/gowvp/owl/internal/core/ipc"
	"github.com/gowvp/owl/internal/core/sms"
	"github.com/gowvp/owl/pkg/gbs/sip"
	"github.com/gowvp/owl/pkg/zlm"
	sdp "github.com/panjjo/gosdp"
)

const playbackStreamPrefix = "pb"

// PlaybackStreamID 同一通道同时只保留一路回放。
func PlaybackStreamID(channelID string) string {
	return playbackStreamPrefix + channelID
}

// IsPlaybackStream 判断 ZLM 流 ID 是否为国标历史回放。
func IsPlaybackStream(streamID string) bool {
	return strings.HasPrefix(streamID, playbackStreamPrefix) && len(streamID) > len(playbackStreamPrefix)
}

func playbackKey(streamID string) string {
	return "playback:" + streamID
}

// PlaybackInput 历史媒体会话参数。Start/End 为录像时间轴上的起止时间。
type PlaybackInput struct {
	Channel    *ipc.Channel
	SMS        *sms.MediaServer
	StreamMode int8
	Start      time.Time
	End        time.Time
}

// Playback 向设备发送历史回放 INVITE，并在 ZLM 上打开独立于实时预览的收流端口。
// 返回的 streamID 用于播放地址和停止回放，不会替换同一通道的实时流。
func (g *GB28181API) Playback(in *PlaybackInput) (string, error) {
	if in == nil || in.Channel == nil || in.SMS == nil {
		return "", fmt.Errorf("playback input is incomplete")
	}
	if !in.End.After(in.Start) {
		return "", fmt.Errorf("invalid playback range")
	}
	log := slog.With("deviceID", in.Channel.DeviceID, "channelID", in.Channel.ChannelID)
	ch, ok := g.svr.memoryStorer.GetChannel(in.Channel.DeviceID, in.Channel.ChannelID)
	if !ok {
		return "", ErrChannelNotExist
	}
	if !ch.device.IsOnline {
		return "", ErrDeviceOffline
	}

	streamID := PlaybackStreamID(in.Channel.ID)
	ch.device.playMutex.Lock()
	retired := g.retirePlayback(streamID)
	ch.device.playMutex.Unlock()
	if retired != "" {
		g.closeRTP(in.SMS, retired)
		time.Sleep(200 * time.Millisecond)
	}

	ch.device.playMutex.Lock()
	defer ch.device.playMutex.Unlock()

	ssrc := g.getSSRC(1)
	key := playbackKey(streamID)
	session := &Streams{
		T:         1,
		DeviceID:  in.Channel.DeviceID,
		ChannelID: in.Channel.ChannelID,
		StreamID:  streamID,
		ssrc:      ssrc,
		S:         in.Start,
		E:         in.End,
		media:     in.SMS,
	}
	g.streams.Store(key, session)

	ssrcVal, _ := strconv.ParseUint(ssrc, 10, 64)
	port, err := g.openRTP(in.SMS, streamID, in.StreamMode, ssrcVal)
	if err != nil {
		g.streams.Delete(key)
		return "", err
	}
	if err := g.sipInvite(ch, in.Channel.DeviceID, in.StreamMode, in.SMS.GetSDPIP(), port, session, "Playback", in.Start, in.End); err != nil {
		g.streams.Delete(key)
		g.closeRTP(in.SMS, streamID)
		return "", err
	}
	log.Info("历史回放已建立", "stream", streamID, "start", in.Start, "end", in.End)
	return streamID, nil
}

// StopPlayback 结束历史回放会话。重复调用是空操作。
func (g *GB28181API) StopPlayback(ctx context.Context, streamID string) error {
	if g == nil || g.svr == nil || streamID == "" {
		return nil
	}
	stream, ok := g.streams.LoadAndDelete(playbackKey(streamID))
	if !ok {
		return nil
	}
	ch, found := g.svr.memoryStorer.GetChannel(stream.DeviceID, stream.ChannelID)
	if found && stream.Resp != nil {
		req := sip.NewRequestFromResponse(sip.MethodBYE, stream.Resp)
		req.SetDestination(ch.Source())
		req.SetConnection(ch.Conn())
		_, _ = g.svr.Request(req)
	}
	g.closeRTP(stream.media, streamID)
	return nil
}

func (g *GB28181API) retirePlayback(streamID string) string {
	stream, ok := g.streams.LoadAndDelete(playbackKey(streamID))
	if !ok || stream.Resp == nil {
		if ok {
			return streamID
		}
		return ""
	}
	ch, found := g.svr.memoryStorer.GetChannel(stream.DeviceID, stream.ChannelID)
	if found {
		req := sip.NewRequestFromResponse(sip.MethodBYE, stream.Resp)
		req.SetDestination(ch.Source())
		req.SetConnection(ch.Conn())
		_, _ = g.svr.Request(req)
	}
	return streamID
}

func (g *GB28181API) closeRTP(ms *sms.MediaServer, streamID string) {
	if ms == nil || streamID == "" {
		return
	}
	_, _ = g.sms.CloseRTPServer(ms, zlm.CloseRTPServerRequest{StreamID: streamID})
}

func (g *GB28181API) openRTP(ms *sms.MediaServer, streamID string, streamMode int8, ssrc uint64) (int, error) {
	resp, err := g.sms.OpenRTPServer(ms, zlm.OpenRTPServerRequest{
		TCPMode:  streamMode,
		StreamID: streamID,
		SSRC:     ssrc,
	})
	if err == nil {
		return resp.Port, nil
	}
	if !strings.Contains(err.Error(), "already exists") && !strings.Contains(err.Error(), "-300") {
		return 0, err
	}
	_, _ = g.sms.CloseRTPServer(ms, zlm.CloseRTPServerRequest{StreamID: streamID})
	time.Sleep(200 * time.Millisecond)
	resp, err = g.sms.OpenRTPServer(ms, zlm.OpenRTPServerRequest{
		TCPMode:  streamMode,
		StreamID: streamID,
		SSRC:     ssrc,
	})
	if err != nil {
		return 0, err
	}
	return resp.Port, nil
}

// buildSessionSDP 构造实时或历史会话的 SDP。
// 音频不单独占一路 m=，而是由 PS 承载；f= 行向设备声明接收 G.711。
// 历史会话的 t= 使用 Unix 秒。gosdp 对非零时间写出的就是 Unix 秒。
func buildSessionSDP(name, deviceID, channelID, ip string, port int, streamMode int8, ssrc string, start, end time.Time) []byte {
	protocol := "TCP/RTP/AVP"
	if streamMode == 0 {
		protocol = "RTP/AVP"
	}
	video := sdp.Media{
		Description: sdp.MediaDescription{
			Type:     "video",
			Port:     port,
			Formats:  []string{"96", "97", "98", "99"},
			Protocol: protocol,
		},
	}
	video.AddAttribute("recvonly")
	switch streamMode {
	case 1:
		video.AddAttribute("setup", "passive")
		video.AddAttribute("connection", "new")
	case 2:
		video.AddAttribute("setup", "active")
		video.AddAttribute("connection", "new")
	}
	video.AddAttribute("rtpmap", "96", "PS/90000")
	video.AddAttribute("rtpmap", "97", "MPEG4/90000")
	video.AddAttribute("rtpmap", "98", "H264/90000")
	video.AddAttribute("rtpmap", "99", "H265/90000")

	timing := sdp.Timing{}
	if name == "Playback" {
		timing.Start = start
		timing.End = end
	}
	msg := &sdp.Message{
		Version: 0,
		Origin: sdp.Origin{
			Username:    deviceID,
			NetworkType: "IN",
			AddressType: "IP4",
			Address:     ip,
		},
		Name: name,
		URI:  fmt.Sprintf("%s:0", channelID),
		Connection: sdp.ConnectionData{
			NetworkType: "IN",
			AddressType: "IP4",
			IP:          net.ParseIP(ip),
		},
		Timing: []sdp.Timing{timing},
		Medias: []sdp.Media{video},
		SSRC:   ssrc,
	}
	body := msg.Append(nil).AppendTo(nil)
	body = append(body, "f=v/////a/1/8/1\r\n"...)
	return body
}

// sipInvite 发送实时或历史 INVITE。Subject 里的 SSRC 必须和 SDP y= 一致。
func (g *GB28181API) sipInvite(ch *Channel, deviceID string, streamMode int8, sdpIP string, port int, stream *Streams, sessionName string, start, end time.Time) error {
	cfg := g.sipConfig()
	address := g.svr.addressFor(cfg)
	ip4str, err := GetIP(sdpIP)
	if err != nil {
		return err
	}
	body := buildSessionSDP(sessionName, deviceID, ch.ChannelID, ip4str, port, streamMode, stream.ssrc, start, end)
	slog.Debug("INVITE SDP", "session", sessionName, "ssrc", stream.ssrc, "channelID", ch.ChannelID, "body", string(body))

	dev := ch.device
	conn := dev.conn
	source := dev.source
	transport := "UDP"
	if source != nil && source.Network() == "tcp" {
		transport = "TCP"
	}
	viaHost := resolveHost(cfg.Host)
	if viaHost == "" && conn != nil {
		if host, _, err := net.SplitHostPort(conn.LocalAddr().String()); err == nil {
			viaHost = host
		}
	}
	if viaHost == "" {
		viaHost = address.URI.FHost
	}
	deviceHost := cfg.GetDomain()
	if source != nil {
		deviceHost = source.String()
	}
	toURI, _ := sip.ParseURI(fmt.Sprintf("sip:%s@%s", ch.ChannelID, deviceHost))
	toAddr := &sip.Address{URI: toURI, Params: sip.NewParams()}
	contact := &sip.Address{URI: address.URI, Params: sip.NewParams()}
	fromURI, _ := sip.ParseURI(fmt.Sprintf("sip:%s@%s", cfg.ID, cfg.GetDomain()))
	hb := sip.NewHeaderBuilder().
		SetMethod(sip.MethodInvite).
		SetTo(toAddr).
		SetContact(contact).
		AddVia(&sip.ViaHop{
			ProtocolName:    "SIP",
			ProtocolVersion: "2.0",
			Transport:       transport,
			Host:            viaHost,
			Params:          sip.NewParams().Add("branch", sip.String{Str: sip.GenerateBranch()}),
		}).
		SetFrom(&sip.Address{URI: fromURI, Params: sip.NewParams().Add("tag", sip.String{Str: sip.RandString(5)})}).
		SetContentType(&sip.ContentTypeSDP).
		SetSubject(fmt.Sprintf("%s:%s,%s:%s", ch.ChannelID, stream.ssrc, cfg.ID, "0"))
	req := sip.NewRequest("", sip.MethodInvite, toAddr.URI, sip.DefaultSipVersion, hb.Build(), body)
	req.SetDestination(source)
	req.SetConnection(conn)
	tx, err := g.svr.Request(req)
	if err != nil {
		return err
	}
	resp, err := sipResponse(tx)
	if err != nil {
		return err
	}
	if contactHeader, _ := resp.Contact(); contactHeader == nil {
		resp.AppendHeader(&sip.ContactHeader{
			DisplayName: address.DisplayName,
			Address:     &sip.URI{FUser: sip.String{Str: cfg.ID}, FHost: cfg.GetDomain()},
			Params:      sip.NewParams(),
		})
	}
	stream.Resp = resp
	ackReq := sip.NewRequestFromResponse(sip.MethodACK, resp)
	return tx.Request(ackReq)
}

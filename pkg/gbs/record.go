package gbs

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gowvp/owl/pkg/gbs/sip"
)

// MessageRecordInfoResponse 设备录像检索应答。一次查询可能分成多条 MESSAGE。
type MessageRecordInfoResponse struct {
	CmdType  string       `xml:"CmdType"`
	SN       int          `xml:"SN"`
	DeviceID string       `xml:"DeviceID"`
	SumNum   int          `xml:"SumNum"`
	Item     []RecordItem `xml:"RecordList>Item"`
}

// RecordItem 单条录像文件。
type RecordItem struct {
	DeviceID  string `xml:"DeviceID"`
	Name      string `xml:"Name"`
	FilePath  string `xml:"FilePath"`
	Address   string `xml:"Address"`
	StartTime string `xml:"StartTime"`
	EndTime   string `xml:"EndTime"`
	Secrecy   int    `xml:"Secrecy"`
	Type      string `xml:"Type"`
}

// RecordSegment 返回给调用方的录像时间段，时间为 Unix 秒。
type RecordSegment struct {
	DeviceID string `json:"device_id"`
	Name     string `json:"name"`
	FilePath string `json:"file_path"`
	Address  string `json:"address"`
	Start    int64  `json:"start"`
	End      int64  `json:"end"`
	Type     string `json:"type"`
}

type recordHub struct {
	mu      sync.Mutex
	seq     atomic.Uint32
	waiters map[int]*recordWait
}

type recordWait struct {
	mu    sync.Mutex
	items []RecordSegment
	sum   int
	seen  bool
	done  chan struct{}
	once  sync.Once
}

func newRecordHub() *recordHub {
	return &recordHub{waiters: map[int]*recordWait{}}
}

func (h *recordHub) nextSN() int {
	n := h.seq.Add(1) % 1000000
	if n == 0 {
		n = 1
	}
	return int(n)
}

func (h *recordHub) register(sn int) *recordWait {
	w := &recordWait{done: make(chan struct{})}
	h.mu.Lock()
	h.waiters[sn] = w
	h.mu.Unlock()
	return w
}

func (h *recordHub) remove(sn int) {
	h.mu.Lock()
	delete(h.waiters, sn)
	h.mu.Unlock()
}

func (h *recordHub) push(sn, sum int, items []RecordSegment) {
	h.mu.Lock()
	w := h.waiters[sn]
	h.mu.Unlock()
	if w == nil {
		return
	}
	w.add(sum, items)
}

func (w *recordWait) add(sum int, items []RecordSegment) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.seen = true
	w.sum = sum
	for _, item := range items {
		if containsSegment(w.items, item) {
			continue
		}
		w.items = append(w.items, item)
	}
	if sum == 0 || len(w.items) >= sum {
		w.finish()
	}
}

func (w *recordWait) finish() {
	w.once.Do(func() { close(w.done) })
}

func (w *recordWait) snapshot() (items []RecordSegment, seen bool, sum int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := append([]RecordSegment(nil), w.items...)
	sort.Slice(out, func(i, j int) bool { return out[i].Start < out[j].Start })
	return out, w.seen, w.sum
}

func containsSegment(items []RecordSegment, item RecordSegment) bool {
	for _, old := range items {
		if old.Start == item.Start && old.End == item.End && old.FilePath == item.FilePath && old.DeviceID == item.DeviceID {
			return true
		}
	}
	return false
}

func segmentsFromItems(items []RecordItem) []RecordSegment {
	out := make([]RecordSegment, 0, len(items))
	for _, item := range items {
		start, ok := parseRecordTime(item.StartTime)
		if !ok {
			continue
		}
		end, ok := parseRecordTime(item.EndTime)
		if !ok || end <= start {
			continue
		}
		out = append(out, RecordSegment{
			DeviceID: item.DeviceID,
			Name:     item.Name,
			FilePath: item.FilePath,
			Address:  item.Address,
			Start:    start,
			End:      end,
			Type:     item.Type,
		})
	}
	return out
}

func parseRecordTime(value string) (int64, bool) {
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		t, err := time.ParseInLocation(layout, value, time.Local)
		if err == nil {
			return t.Unix(), true
		}
	}
	return 0, false
}

// sipMessageRecordInfo 接收设备分片返回的录像列表。
func (g *GB28181API) sipMessageRecordInfo(ctx *sip.Context) {
	msg, err := decodeRecordInfo(ctx.Request.Body())
	if err != nil {
		slog.Error("RecordInfo 解析失败", "err", err)
		ctx.String(400, "xml err")
		return
	}
	if g.records != nil {
		g.records.push(msg.SN, msg.SumNum, segmentsFromItems(msg.Item))
	}
	ctx.String(200, "OK")
}

func decodeRecordInfo(body []byte) (*MessageRecordInfoResponse, error) {
	msg := &MessageRecordInfoResponse{}
	if err := sip.XMLDecode(body, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

// QueryRecords 向录像机查询通道在时间范围内的录像。
// 设备按 SumNum 分多条 MESSAGE 回传，收齐或超时后返回已收到的片段。
func (g *GB28181API) QueryRecords(ctx context.Context, deviceID, channelID string, start, end time.Time) ([]RecordSegment, error) {
	if g.svr == nil || g.records == nil {
		return nil, fmt.Errorf("sip server not ready")
	}
	if !end.After(start) {
		return nil, fmt.Errorf("invalid record range")
	}
	dev, ok := g.svr.memoryStorer.Load(deviceID)
	if !ok || !dev.IsOnline {
		return nil, ErrDeviceOffline
	}

	sn := g.records.nextSN()
	wait := g.records.register(sn)
	defer g.records.remove(sn)

	body := sip.GetRecordInfoXML(channelID, sn, start.Unix(), end.Unix())
	slog.Info("查询设备录像", "device_id", deviceID, "channel_id", channelID, "sn", sn, "start", start, "end", end)
	if _, err := g.svr.wrapRequest(dev, sip.MethodMessage, &sip.ContentTypeXML, body); err != nil {
		return nil, err
	}

	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-wait.done:
		items, _, _ := wait.snapshot()
		return items, nil
	case <-timer.C:
		items, seen, sum := wait.snapshot()
		if seen && (sum == 0 || len(items) > 0) {
			slog.Info("录像查询在超时前返回部分结果", "sn", sn, "got", len(items), "sum", sum)
			return items, nil
		}
		return nil, fmt.Errorf("录像查询超时")
	}
}

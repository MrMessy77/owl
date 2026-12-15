package gbs

import (
	"strings"
	"testing"
	"time"
)

func TestLiveSDPKeepsAudioAndRealtimeClock(t *testing.T) {
	body := string(buildPlaySDP("34020000001320000001", "34020000001320000002", "192.0.2.10", 30000, 1, "0100000001"))
	for _, want := range []string{"s=Play\r\n", "t=0 0\r\n", "a=recvonly\r\n", "a=rtpmap:96 PS/90000\r\n", "f=v/////a/1/8/1\r\n", "y=0100000001\r\n"} {
		if !strings.Contains(body, want) {
			t.Fatalf("实时 SDP 缺少 %q\n%s", want, body)
		}
	}
	if strings.Contains(body, "s=Playback") {
		t.Fatalf("实时 SDP 被写成了回放: %s", body)
	}
}

func TestPlaybackSDPUsesRangeAndAudio(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	end := start.Add(time.Hour)
	body := string(buildSessionSDP("Playback", "34020000001320000001", "34020000001320000002", "192.0.2.10", 30001, 1, "1100000001", start, end))
	for _, want := range []string{
		"s=Playback\r\n",
		"u=34020000001320000002:0\r\n",
		"t=1700000000 1700003600\r\n",
		"f=v/////a/1/8/1\r\n",
		"y=1100000001\r\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("回放 SDP 缺少 %q\n%s", want, body)
		}
	}
}

func TestRecordInfoAssembly(t *testing.T) {
	body := []byte(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
<CmdType>RecordInfo</CmdType>
<SN>7</SN>
<DeviceID>34020000001320000002</DeviceID>
<SumNum>2</SumNum>
<RecordList Num="1">
<Item>
<DeviceID>34020000001320000002</DeviceID>
<Name>rec</Name>
<StartTime>2026-12-14T08:00:00</StartTime>
<EndTime>2026-12-14T08:30:00</EndTime>
<Type>time</Type>
</Item>
</RecordList>
</Response>`)
	msg, err := decodeRecordInfo(body)
	if err != nil {
		t.Fatal(err)
	}
	if msg.SN != 7 || msg.SumNum != 2 || len(msg.Item) != 1 {
		t.Fatalf("解析结果异常: %+v", msg)
	}
	hub := newRecordHub()
	wait := hub.register(msg.SN)
	hub.push(msg.SN, msg.SumNum, segmentsFromItems(msg.Item))
	select {
	case <-wait.done:
		t.Fatal("未收齐不应结束")
	default:
	}
	second := segmentsFromItems([]RecordItem{{
		DeviceID:  "34020000001320000002",
		StartTime: "2026-12-14T08:00:00",
		EndTime:   "2026-12-14T08:30:00",
	}})
	hub.push(msg.SN, msg.SumNum, second)
	hub.push(msg.SN, msg.SumNum, segmentsFromItems([]RecordItem{{
		DeviceID:  "34020000001320000002",
		StartTime: "2026-12-14T09:00:00",
		EndTime:   "2026-12-14T09:10:00",
	}}))
	select {
	case <-wait.done:
	default:
		t.Fatal("收齐后应结束")
	}
	items, _, _ := wait.snapshot()
	if len(items) != 2 || items[0].Start >= items[1].Start {
		t.Fatalf("片段数量或顺序错误: %+v", items)
	}
}

func TestPlaybackStreamID(t *testing.T) {
	id := PlaybackStreamID("ch123")
	if id != "pbch123" || !IsPlaybackStream(id) || IsPlaybackStream("ch123") {
		t.Fatalf("回放流 ID 不正确: %s", id)
	}
}

package stream

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/bluenviron/mediacommon/v2/pkg/codecs/h264"
	h265codec "github.com/bluenviron/mediacommon/v2/pkg/codecs/h265"
	"github.com/bluenviron/mediacommon/v2/pkg/formats/mpegts"
	tscodecs "github.com/bluenviron/mediacommon/v2/pkg/formats/mpegts/codecs"

	"camcord/internal/iotimeout"
)

type mpegtsVideoCodec int

const (
	mpegtsVideoCodecH264 mpegtsVideoCodec = iota
	mpegtsVideoCodecH265
)

type mpegtsMuxer struct {
	mu    sync.Mutex
	f     *os.File
	bw    *bufio.Writer
	w     *mpegts.Writer
	track *mpegts.Track

	codec   mpegtsVideoCodec
	h264DTS *h264.DTSExtractor
	h265DTS *h265codec.DTSExtractor
	closed  bool

	vps []byte
	sps []byte
	pps []byte
}

func newMPEGTSMuxer(filePath string, codec mpegtsVideoCodec, vps, sps, pps []byte) (*mpegtsMuxer, error) {
	f, err := iotimeout.Do(context.Background(), 5*time.Second, "open ts file", func(context.Context) (*os.File, error) {
		return os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	})
	if err != nil {
		return nil, err
	}

	m := &mpegtsMuxer{
		f:     f,
		bw:    bufio.NewWriterSize(f, 256*1024),
		codec: codec,
		vps:   vps,
		sps:   sps,
		pps:   pps,
	}

	switch codec {
	case mpegtsVideoCodecH265:
		m.track = &mpegts.Track{Codec: &tscodecs.H265{}}
	default:
		m.track = &mpegts.Track{Codec: &tscodecs.H264{}}
	}
	tw := &mpegts.Writer{W: m.bw, Tracks: []*mpegts.Track{m.track}}
	if err := tw.Initialize(); err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := tw.WriteTables(); err != nil {
		_ = f.Close()
		return nil, err
	}
	_ = m.bw.Flush()

	m.w = tw
	return m, nil
}

func (m *mpegtsMuxer) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil
	}
	m.closed = true

	_ = m.bw.Flush()
	return m.f.Close()
}

func (m *mpegtsMuxer) WriteH264(au [][]byte, pts int64) error {
	if len(au) == 0 {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("muxer closed")
	}

	if m.codec != mpegtsVideoCodecH264 {
		return fmt.Errorf("muxer codec mismatch")
	}

	var filtered [][]byte
	idrPresent := false
	videoPresent := false

	for _, nalu := range au {
		if len(nalu) == 0 {
			continue
		}
		typ := h264.NALUType(nalu[0] & 0x1F)
		switch typ {
		case h264.NALUTypeSPS:
			m.sps = append([]byte(nil), nalu...)
			continue
		case h264.NALUTypePPS:
			m.pps = append([]byte(nil), nalu...)
			continue
		case h264.NALUTypeAccessUnitDelimiter:
			continue
		case h264.NALUTypeIDR:
			idrPresent = true
			videoPresent = true
		case h264.NALUTypeNonIDR:
			videoPresent = true
		}
		filtered = append(filtered, nalu)
	}

	if len(filtered) == 0 || !videoPresent {
		return nil
	}

	if m.h264DTS == nil {
		if !idrPresent {
			return nil
		}
		d := &h264.DTSExtractor{}
		d.Initialize()
		m.h264DTS = d
	}

	if idrPresent && m.sps != nil && m.pps != nil {
		filtered = append([][]byte{m.sps, m.pps}, filtered...)
	}

	dts, err := m.h264DTS.Extract(filtered, pts)
	if err != nil {
		return err
	}

	if err := m.w.WriteH264(m.track, pts, dts, filtered); err != nil {
		return err
	}

	return m.bw.Flush()
}

func (m *mpegtsMuxer) WriteH265(au [][]byte, pts int64) error {
	if len(au) == 0 {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("muxer closed")
	}
	if m.codec != mpegtsVideoCodecH265 {
		return fmt.Errorf("muxer codec mismatch")
	}

	randomAccess := h265codec.IsRandomAccess(au)

	var filtered [][]byte
	videoPresent := false

	for _, nalu := range au {
		if len(nalu) < 2 {
			continue
		}
		typ := h265codec.NALUType((nalu[0] >> 1) & 0x3F)
		switch typ {
		case h265codec.NALUType_VPS_NUT:
			m.vps = append([]byte(nil), nalu...)
			continue
		case h265codec.NALUType_SPS_NUT:
			m.sps = append([]byte(nil), nalu...)
			continue
		case h265codec.NALUType_PPS_NUT:
			m.pps = append([]byte(nil), nalu...)
			continue
		case h265codec.NALUType_AUD_NUT:
			continue
		}

		if typ <= 31 {
			videoPresent = true
		}
		filtered = append(filtered, nalu)
	}

	if len(filtered) == 0 || !videoPresent {
		return nil
	}

	if m.h265DTS == nil {
		if !randomAccess {
			return nil
		}
		d := &h265codec.DTSExtractor{}
		d.Initialize()
		m.h265DTS = d
	}

	if randomAccess && m.vps != nil && m.sps != nil && m.pps != nil {
		filtered = append([][]byte{m.vps, m.sps, m.pps}, filtered...)
	}

	dts, err := m.h265DTS.Extract(filtered, pts)
	if err != nil {
		return err
	}

	if err := m.w.WriteH265(m.track, pts, dts, filtered); err != nil {
		return err
	}

	return m.bw.Flush()
}

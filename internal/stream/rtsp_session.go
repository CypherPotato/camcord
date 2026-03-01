package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/bluenviron/gortsplib/v5/pkg/format/rtph264"
	"github.com/bluenviron/gortsplib/v5/pkg/format/rtph265"
	"github.com/pion/rtp"
)

func sanitizeRTSPError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s", sanitizeRTSPCredentials(err.Error()))
}

func (cs *CameraStream) runRTSPSession(ctx context.Context, outTSPath string, rtspURL string) error {
	var warnMu sync.Mutex
	var lostTotal uint64
	var lostLastLog time.Time
	var decodeWarnCount uint64
	var decodeWarnLastLog time.Time
	var h26xDecodeCount uint64
	var h26xDecodeLastLog time.Time
	var tsWriteErrLastLog time.Time

	shouldLog := func(last *time.Time, every time.Duration) bool {
		now := time.Now()
		if last.IsZero() || now.Sub(*last) >= every {
			*last = now
			return true
		}
		return false
	}

	u, err := base.ParseURL(rtspURL)
	if err != nil {
		cs.setState("error", fmt.Sprintf("Invalid RTSP URL: %v", err))
		return err
	}

	c := &gortsplib.Client{
		Scheme:                u.Scheme,
		Host:                  u.Host,
		ReadTimeout:           10 * time.Second,
		WriteTimeout:          10 * time.Second,
		InitialUDPReadTimeout: 3 * time.Second,
		OnDecodeError: func(err error) {
			warnMu.Lock()
			decodeWarnCount++
			count := decodeWarnCount
			ok := shouldLog(&decodeWarnLastLog, 10*time.Second)
			warnMu.Unlock()

			if ok {
				cs.log.Warnf("stream", "Camera %s decode warning (last 10s=%d): %v", cs.camera.Name, count, err)
				warnMu.Lock()
				decodeWarnCount = 0
				warnMu.Unlock()
			}
		},
		OnPacketsLost: func(n uint64) {
			if n == 0 {
				return
			}

			warnMu.Lock()
			lostTotal += n
			total := lostTotal
			ok := shouldLog(&lostLastLog, 10*time.Second)
			warnMu.Unlock()

			if ok {
				cs.log.Warnf("stream", "Camera %s packets lost (last 10s=%d)", cs.camera.Name, total)
				warnMu.Lock()
				lostTotal = 0
				warnMu.Unlock()
			}
		},
	}

	noPacketTimeout := 30 * time.Second
	if s := cs.db.GetSetting("rtsp_no_packet_timeout_seconds"); s != "" {
		if n, err := time.ParseDuration(s + "s"); err == nil && n >= 5*time.Second {
			noPacketTimeout = n
		}
	}

	var lastPacketUnixNano atomic.Int64
	lastPacketUnixNano.Store(time.Now().UnixNano())

	var closeOnce sync.Once
	requestClose := func(reason string) {
		closeOnce.Do(func() {
			cs.log.Debugf("stream", "Camera %s requesting RTSP close (reason=%s)", cs.camera.Name, reason)
			go c.Close()
		})
	}

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				last := time.Unix(0, lastPacketUnixNano.Load())
				if time.Since(last) > noPacketTimeout {
					cs.log.Warnf("stream", "Camera %s no RTP packets for %s; reconnecting", cs.camera.Name, time.Since(last).Truncate(time.Second))
					requestClose("rtp-timeout")
					return
				}
			}
		}
	}()

	c.OnTransportSwitch = func(switchErr error) {
		proto := "unknown"
		if tr := c.Transport(); tr != nil && tr.Session != nil {
			proto = fmt.Sprintf("%v", tr.Session.Protocol)
		}
		if switchErr != nil {
			cs.log.Warnf("stream", "Camera %s RTSP transport switch (%s): %v", cs.camera.Name, proto, switchErr)
			return
		}
		cs.log.Infof("stream", "Camera %s RTSP transport switched to %s", cs.camera.Name, proto)
	}

	if err := c.Start(); err != nil {
		cs.setState("error", sanitizeRTSPCredentials(fmt.Sprintf("RTSP start failed: %v", err)))
		cs.log.Error("stream", fmt.Sprintf("RTSP start failed for camera %s", cs.camera.Name), sanitizeRTSPError(err))
		return err
	}
	defer c.Close()

	desc, _, err := c.Describe(u)
	if err != nil {
		cs.setState("error", sanitizeRTSPCredentials(fmt.Sprintf("RTSP describe failed: %v", err)))
		cs.log.Error("stream", fmt.Sprintf("RTSP describe failed for camera %s", cs.camera.Name), sanitizeRTSPError(err))
		return err
	}

	var formaH264 *format.H264
	mediH264 := desc.FindFormat(&formaH264)
	if mediH264 != nil && formaH264 != nil {
		_, err = c.Setup(desc.BaseURL, mediH264, 0, 0)
		if err != nil {
			cs.setState("error", sanitizeRTSPCredentials(fmt.Sprintf("RTSP setup failed: %v", err)))
			cs.log.Error("stream", fmt.Sprintf("RTSP setup failed for camera %s", cs.camera.Name), sanitizeRTSPError(err))
			return err
		}

		rtpDec, err := formaH264.CreateDecoder()
		if err != nil {
			cs.setState("error", fmt.Sprintf("RTP decoder init failed: %v", err))
			cs.log.Error("stream", fmt.Sprintf("RTP decoder init failed for camera %s", cs.camera.Name), err)
			return err
		}

		muxer, err := newMPEGTSMuxer(outTSPath, mpegtsVideoCodecH264, nil, formaH264.SPS, formaH264.PPS)
		if err != nil {
			cs.setState("error", fmt.Sprintf("TS mux init failed: %v", err))
			cs.log.Error("stream", fmt.Sprintf("TS mux init failed for camera %s", cs.camera.Name), err)
			return err
		}
		defer muxer.Close()

		c.OnPacketRTP(mediH264, formaH264, func(pkt *rtp.Packet) {
			if ctx.Err() != nil {
				return
			}
			lastPacketUnixNano.Store(time.Now().UnixNano())

			pts, ok := c.PacketPTS(mediH264, pkt)
			if !ok {
				return
			}

			au, err := rtpDec.Decode(pkt)
			if err != nil {
				if errors.Is(err, rtph264.ErrMorePacketsNeeded) {
					return
				}
				if errors.Is(err, rtph264.ErrNonStartingPacketAndNoPrevious) {
					return
				}
				warnMu.Lock()
				h26xDecodeCount++
				count := h26xDecodeCount
				ok := shouldLog(&h26xDecodeLastLog, 10*time.Second)
				warnMu.Unlock()
				if ok {
					cs.log.Warnf("stream", "Camera %s H264 decode error (last 10s=%d): %v", cs.camera.Name, count, err)
					warnMu.Lock()
					h26xDecodeCount = 0
					warnMu.Unlock()
				}
				return
			}

			if err := muxer.WriteH264(au, pts); err != nil {
				warnMu.Lock()
				ok := shouldLog(&tsWriteErrLastLog, 5*time.Second)
				warnMu.Unlock()
				if ok {
					cs.log.Warnf("stream", "Camera %s TS write error: %v", cs.camera.Name, err)
				}
				requestClose("ts-write")
			}
		})
	} else {
		var formaH265 *format.H265
		mediH265 := desc.FindFormat(&formaH265)
		if mediH265 == nil || formaH265 == nil {
			err := fmt.Errorf("no H264/H265 track found")
			cs.setState("error", err.Error())
			cs.log.Error("stream", fmt.Sprintf("RTSP setup failed for camera %s", cs.camera.Name), err)
			return err
		}

		_, err = c.Setup(desc.BaseURL, mediH265, 0, 0)
		if err != nil {
			cs.setState("error", sanitizeRTSPCredentials(fmt.Sprintf("RTSP setup failed: %v", err)))
			cs.log.Error("stream", fmt.Sprintf("RTSP setup failed for camera %s", cs.camera.Name), sanitizeRTSPError(err))
			return err
		}

		rtpDec, err := formaH265.CreateDecoder()
		if err != nil {
			cs.setState("error", fmt.Sprintf("RTP decoder init failed: %v", err))
			cs.log.Error("stream", fmt.Sprintf("RTP decoder init failed for camera %s", cs.camera.Name), err)
			return err
		}

		muxer, err := newMPEGTSMuxer(outTSPath, mpegtsVideoCodecH265, formaH265.VPS, formaH265.SPS, formaH265.PPS)
		if err != nil {
			cs.setState("error", fmt.Sprintf("TS mux init failed: %v", err))
			cs.log.Error("stream", fmt.Sprintf("TS mux init failed for camera %s", cs.camera.Name), err)
			return err
		}
		defer muxer.Close()

		c.OnPacketRTP(mediH265, formaH265, func(pkt *rtp.Packet) {
			if ctx.Err() != nil {
				return
			}
			lastPacketUnixNano.Store(time.Now().UnixNano())

			pts, ok := c.PacketPTS(mediH265, pkt)
			if !ok {
				return
			}

			au, err := rtpDec.Decode(pkt)
			if err != nil {
				if errors.Is(err, rtph265.ErrMorePacketsNeeded) {
					return
				}
				if errors.Is(err, rtph265.ErrNonStartingPacketAndNoPrevious) {
					return
				}
				warnMu.Lock()
				h26xDecodeCount++
				count := h26xDecodeCount
				ok := shouldLog(&h26xDecodeLastLog, 10*time.Second)
				warnMu.Unlock()
				if ok {
					cs.log.Warnf("stream", "Camera %s H265 decode error (last 10s=%d): %v", cs.camera.Name, count, err)
					warnMu.Lock()
					h26xDecodeCount = 0
					warnMu.Unlock()
				}
				return
			}

			if err := muxer.WriteH265(au, pts); err != nil {
				warnMu.Lock()
				ok := shouldLog(&tsWriteErrLastLog, 5*time.Second)
				warnMu.Unlock()
				if ok {
					cs.log.Warnf("stream", "Camera %s TS write error: %v", cs.camera.Name, err)
				}
				requestClose("ts-write")
			}
		})
	}

	_, err = c.Play(nil)
	if err != nil {
		cs.setState("error", sanitizeRTSPCredentials(fmt.Sprintf("RTSP play failed: %v", err)))
		cs.log.Error("stream", fmt.Sprintf("RTSP play failed for camera %s", cs.camera.Name), sanitizeRTSPError(err))
		return err
	}

	now := time.Now()
	cs.mu.Lock()
	cs.state = "connected"
	cs.lastConn = now
	cs.startedAt = now
	cs.errMsg = ""
	cs.mu.Unlock()
	cs.log.Infof("stream", "Camera %s connected successfully", cs.camera.Name)

	go func() {
		<-ctx.Done()
		requestClose("ctx-done")
	}()

	err = c.Wait()
	if ctx.Err() != nil {
		return nil
	}
	if err == nil {
		return fmt.Errorf("RTSP session ended")
	}

	cs.setState("error", sanitizeRTSPCredentials(err.Error()))
	cs.log.Error("stream", fmt.Sprintf("RTSP session ended for camera %s", cs.camera.Name), sanitizeRTSPError(err))
	return err
}

package xiaomi

// Camera control over the session a stream already holds (pan/tilt, zoom, SD card list).
// Each path must be listed in api.allow_paths on its own; none of them exposes the
// Xiaomi login or tokens. Inputs are fixed names or bounded numbers only.

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/miss"
)

func initControl() {
	api.HandleFunc("api/xiaomi/ptz", apiPTZ)
	api.HandleFunc("api/xiaomi/zoom", apiZoom)
	api.HandleFunc("api/xiaomi/sdfiles", apiSDFiles)
	api.HandleFunc("api/xiaomi/sdevents", apiSDEvents)
	api.HandleFunc("api/xiaomi/playback", apiPlayback)
}

type cameraControl interface {
	Motor(operation int) error
	Zoom(value int) error
	SDFiles(timeout time.Duration) ([]miss.SDFile, error)
	SDEvents(day string, timeout time.Duration) ([]miss.SDEvent, error)
}

type playbackControl interface {
	Playback(start int64, speed, offset int) error
}

var errNotConnected = errors.New("camera is not connected (open the stream first)")

// liveCamera finds the connected Xiaomi producer of a stream.
func liveCamera(name string) (cameraControl, error) {
	stream := streams.Get(name)
	if stream == nil {
		return nil, errors.New("no such stream")
	}
	for _, conn := range stream.Conns() {
		if c, ok := conn.(cameraControl); ok {
			return c, nil
		}
	}
	return nil, errNotConnected
}

var motorOps = map[string]int{
	"left":  miss.MotorLeft,
	"right": miss.MotorRight,
	"up":    miss.MotorUp,
	"down":  miss.MotorDown,
	"stop":  miss.MotorStop,
}

// POST /api/xiaomi/ptz?src=<stream>&op=left|right|up|down|stop
func apiPTZ(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	op, ok := motorOps[query.Get("op")]
	if !ok {
		http.Error(w, "wrong op", http.StatusBadRequest)
		return
	}
	cam, err := liveCamera(query.Get("src"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if err = cam.Motor(op); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
	}
}

// POST /api/xiaomi/zoom?src=<stream>&value=10..90 (1x..9x)
func apiZoom(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	value, err := strconv.Atoi(query.Get("value"))
	if err != nil || value < 10 || value > 90 {
		http.Error(w, "wrong value", http.StatusBadRequest)
		return
	}
	cam, err := liveCamera(query.Get("src"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if err = cam.Zoom(value); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
	}
}

// GET /api/xiaomi/sdfiles?src=<stream>
func apiSDFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	cam, err := liveCamera(r.URL.Query().Get("src"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	files, err := cam.SDFiles(15 * time.Second)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	api.ResponseJSON(w, files)
}

// GET /api/xiaomi/sdevents?src=<stream>&day=YYYYMMDD (empty day: all days)
func apiSDEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	cam, err := liveCamera(query.Get("src"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	events, err := cam.SDEvents(query.Get("day"), 15*time.Second)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	api.ResponseJSON(w, events)
}

// POST /api/xiaomi/playback?src=<stream>&start=<unix file start>&speed=1|2|4|8|16[&offset=n]
// Moves the SD card playback of a stream that is already playing back (same session).
func apiPlayback(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	start, err1 := strconv.ParseInt(query.Get("start"), 10, 64)
	speed, err2 := strconv.Atoi(query.Get("speed"))
	offset := 0
	var err3 error
	if s := query.Get("offset"); s != "" {
		offset, err3 = strconv.Atoi(s)
	}
	if err1 != nil || err2 != nil || err3 != nil {
		http.Error(w, "wrong start, speed or offset", http.StatusBadRequest)
		return
	}
	stream := streams.Get(query.Get("src"))
	if stream == nil {
		http.Error(w, "no such stream", http.StatusNotFound)
		return
	}
	for _, conn := range stream.Conns() {
		if pb, ok := conn.(playbackControl); ok {
			if err := pb.Playback(start, speed, offset); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
			return
		}
	}
	http.Error(w, errNotConnected.Error(), http.StatusNotFound)
}

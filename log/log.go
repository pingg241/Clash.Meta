package log

import (
	"fmt"
	"os"
	"sync/atomic"

	"github.com/metacubex/mihomo/common/observable"

	log "github.com/sirupsen/logrus"
)

var (
	// Buffered so a slow subscriber never stalls the data path.
	logCh  = make(chan Event, 1024)
	source = observable.NewObservable[Event](logCh)
	// levelAtomic holds LogLevel; use atomic for lock-free Level()/SetLevel().
	levelAtomic atomic.Int32
)

func init() {
	levelAtomic.Store(int32(INFO))
	log.SetOutput(os.Stdout)
	log.SetLevel(log.DebugLevel)
	log.SetFormatter(&log.TextFormatter{
		FullTimestamp:             true,
		TimestampFormat:           "2006-01-02T15:04:05.000000000Z07:00",
		EnvironmentOverrideColors: true,
	})
}

type Event struct {
	LogLevel LogLevel
	Payload  string
}

func (e *Event) Type() string {
	return e.LogLevel.String()
}

// emit formats and dispatches a log event only when the level is enabled.
// Channel send is non-blocking so hot paths never wait on UI/log consumers.
func emit(lv LogLevel, format string, v ...any) {
	if lv < Level() {
		return
	}
	event := newLog(lv, format, v...)
	select {
	case logCh <- event:
	default:
		// drop when the ring is full — prefer proxy throughput over perfect logs
	}
	print(event)
}

func Infoln(format string, v ...any) {
	emit(INFO, format, v...)
}

func Warnln(format string, v ...any) {
	emit(WARNING, format, v...)
}

func Errorln(format string, v ...any) {
	emit(ERROR, format, v...)
}

func Debugln(format string, v ...any) {
	emit(DEBUG, format, v...)
}

func Fatalln(format string, v ...any) {
	log.Fatalf(format, v...)
}

func Subscribe() observable.Subscription[Event] {
	sub, _ := source.Subscribe()
	return sub
}

func UnSubscribe(sub observable.Subscription[Event]) {
	source.UnSubscribe(sub)
}

func Level() LogLevel {
	return LogLevel(levelAtomic.Load())
}

func SetLevel(newLevel LogLevel) {
	levelAtomic.Store(int32(newLevel))
}

func print(data Event) {
	if data.LogLevel < Level() {
		return
	}

	switch data.LogLevel {
	case INFO:
		log.Infoln(data.Payload)
	case WARNING:
		log.Warnln(data.Payload)
	case ERROR:
		log.Errorln(data.Payload)
	case DEBUG:
		log.Debugln(data.Payload)
	}
}

func newLog(logLevel LogLevel, format string, v ...any) Event {
	return Event{
		LogLevel: logLevel,
		Payload:  fmt.Sprintf(format, v...),
	}
}

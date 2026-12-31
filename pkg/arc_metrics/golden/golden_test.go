// Writes what Go Arc says when every value is a different number. golden.py runs this file and
// makes ../golden_tests.blood from it.
package metrics

import (
	"encoding/json"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestWriteGolden(t *testing.T) {
	m := &Metrics{startTime: time.Now()}
	var n int64
	fill(reflect.ValueOf(m).Elem(), "", &n)
	// Seconds, with digits that show how they are cut.
	m.flushFailureLatchAgeNS.Store(1_234_567_999)
	m.bufferOldestAgeNS.Store(2_000_001_999)
	m.ingestPublishDelay.maxNS.Store(3_050_000_100)
	m.dbWaitMicros.Store(4_000_009)
	m.httpLatencySum.Store(5_678_901)
	m.httpLatencyCount.Store(0)
	for i := range m.httpLatencyBuckets {
		m.httpLatencyCount.Add(m.httpLatencyBuckets[i].Load())
	}
	m.icebergExport.oldestPendingNS.Store(0)
	m.fileRegistrationOldestPending.Store(0)
	j, err := json.Marshal(m.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	out := os.Getenv("GOLDEN_OUT")
	os.WriteFile(out+"/text", []byte(m.PrometheusFormat()), 0o600)
	os.WriteFile(out+"/json", j, 0o600)
}

func fill(v reflect.Value, name string, n *int64) {
	switch v.Kind() {
	case reflect.Struct:
		switch p := unsafe.Pointer(v.UnsafeAddr()); v.Type() {
		case reflect.TypeOf(atomic.Int64{}):
			*n++
			(*atomic.Int64)(p).Store(*n * 1_000_003)
			return
		case reflect.TypeOf(atomic.Bool{}):
			(*atomic.Bool)(p).Store(true)
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if f := v.Type().Field(i); f.Type != reflect.TypeOf(time.Time{}) {
				fill(v.Field(i), f.Name, n)
			}
		}
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			fill(v.Index(i), name, n)
		}
	}
}

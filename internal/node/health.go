package node

import (
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

type healthBucket struct {
	snapshot model.RequestMetricSnapshot
	changed  time.Time
	acked    bool
}

type healthBuffer struct {
	mu      sync.Mutex
	buckets map[model.RequestMetricKey]healthBucket
}

func (buffer *healthBuffer) addRequest(delta model.RequestMetricSnapshot) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	if buffer.buckets == nil {
		buffer.buckets = make(map[model.RequestMetricKey]healthBucket)
	}
	key := delta.Key()
	snapshot := buffer.buckets[key].snapshot
	delta.OK += snapshot.OK
	delta.Err += snapshot.Err
	delta.FairShare += snapshot.FairShare
	delta.Queue += snapshot.Queue
	delta.HTTP += snapshot.HTTP
	delta.Timeout += snapshot.Timeout
	delta.Quota += snapshot.Quota
	delta.Reconnect += snapshot.Reconnect
	delta.Other += snapshot.Other
	buffer.buckets[key] = healthBucket{snapshot: delta, changed: time.Now()}
}

func (buffer *healthBuffer) add(snapshots []model.RequestMetricSnapshot, node, epoch string) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	if buffer.buckets == nil {
		buffer.buckets = make(map[model.RequestMetricKey]healthBucket)
	}
	for _, snapshot := range snapshots {
		snapshot.Node, snapshot.RunEpoch = node, epoch
		key := snapshot.Key()
		if previous, ok := buffer.buckets[key]; ok && previous.snapshot == snapshot {
			continue
		}
		buffer.buckets[key] = healthBucket{snapshot: snapshot, changed: time.Now()}
	}
}

func (buffer *healthBuffer) pending(now time.Time, replay bool) []model.RequestMetricSnapshot {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	var snapshots []model.RequestMetricSnapshot
	for key, bucket := range buffer.buckets {
		if bucket.acked && now.Sub(bucket.changed) > 15*time.Minute {
			delete(buffer.buckets, key)
			continue
		}
		if replay {
			bucket.acked = false
			buffer.buckets[key] = bucket
		}
		if !bucket.acked && len(snapshots) < 256 {
			snapshots = append(snapshots, bucket.snapshot)
		}
	}
	return snapshots
}

func (buffer *healthBuffer) ack(snapshots []model.RequestMetricSnapshot) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	for _, snapshot := range snapshots {
		key := snapshot.Key()
		if bucket, ok := buffer.buckets[key]; ok && bucket.snapshot == snapshot {
			bucket.acked = true
			buffer.buckets[key] = bucket
		}
	}
}

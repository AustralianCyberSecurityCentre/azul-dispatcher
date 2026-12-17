package manager

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/consumer"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pauser"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pipeline"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/provider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/kvprovider"
	st "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/settings"
	"github.com/stretchr/testify/require"
)

func setupConsumerManager(t *testing.T) *ConsumerManager {
	prov, err := provider.NewMemoryProvider()
	if err != nil {
		panic(err)
	}
	kvprov, err := kvprovider.NewMemoryProviders()
	require.Nil(t, err)
	emptyPipe := pipeline.NewConsumePipeline([]pipeline.ConsumeAction{}, nil)
	consumerManager := NewConsumerManager(prov, emptyPipe, emptyPipe, kvprov)
	return consumerManager
}

func TestGetLastPauseTimeAndDeletePluginConsumers(t *testing.T) {
	// Setup event readers that will eventually be deleted.
	cm := setupConsumerManager(t)
	reader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["a"] = reader

	reader, err = newEventReader(cm.prov, "b", &consumer.ConsumeParams{IsTask: false}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["b"] = reader

	ctx := context.Background()
	// No Pause time set
	err = pauser.ClearLastPauseTime(ctx, cm.kvstore)
	require.Nil(t, err)
	isPaused, lastPauseTime, err := cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: true})
	require.False(t, isPaused)
	require.Equal(t, time.Time{}, lastPauseTime)
	isPaused, lastPauseTime, err = cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: false})
	require.False(t, isPaused)
	require.Equal(t, time.Time{}, lastPauseTime)
	_, ok := cm.eventReaders["a"]
	require.True(t, ok)
	// Pause time set to roughly now
	err = pauser.PausePluginProcessing(ctx, cm.kvstore)
	require.Nil(t, err)
	isPaused, lastPauseTime, err = cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: true})
	require.True(t, isPaused)
	require.Equal(t, time.Time{}, lastPauseTime)
	isPaused, lastPauseTime, err = cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: false})
	require.False(t, isPaused)
	require.Equal(t, time.Time{}, lastPauseTime)
	// Plugin consumer should be deleted but not ingestor
	_, ok = cm.eventReaders["a"]
	require.False(t, ok)
	_, ok = cm.eventReaders["b"]
	require.True(t, ok)
	setLastPauseTime := time.Now().Add(-pauser.PAUSE_TIME_BEFORE_RESUME - time.Duration(1)*time.Minute)
	// pause time set to unpause but reboot plugin consumer time.
	cm.kvstore.PausePluginProcessingStartTime.Set(ctx, pauser.PAUSE_PLUGIN_FLAG_KEY, setLastPauseTime, 0)
	isPaused, lastPauseTime, err = cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: true})
	require.False(t, isPaused)
	require.Equal(t, setLastPauseTime.Format(time.RFC3339), lastPauseTime.Format(time.RFC3339))
	isPaused, lastPauseTime, err = cm.getLastPauseTimeAndDeletePluginConsumers(&consumer.ConsumeParams{IsTask: false})
	require.False(t, isPaused)
	require.Equal(t, time.Time{}, lastPauseTime)
}

func TestDeleteAllPluginEventReaders(t *testing.T) {
	cm := setupConsumerManager(t)
	reader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["a"] = reader
	reader, err = newEventReader(cm.prov, "c", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["c"] = reader

	reader, err = newEventReader(cm.prov, "b", &consumer.ConsumeParams{IsTask: false}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["b"] = reader
	reader, err = newEventReader(cm.prov, "d", &consumer.ConsumeParams{IsTask: false}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["d"] = reader

	// Verify all plugins with istask set to true are deleted.
	cm.DeleteAllPluginEventReaders()
	_, ok := cm.eventReaders["b"]
	require.True(t, ok)
	_, ok = cm.eventReaders["d"]
	require.True(t, ok)

	_, ok = cm.eventReaders["a"]
	require.False(t, ok)
	_, ok = cm.eventReaders["c"]
	require.False(t, ok)
	require.True(t, true)

}

func TestDeleteOldConsumers(t *testing.T) {
	cm := setupConsumerManager(t)
	// No consumers works without breaking anything
	cm.CheckAndDeleteOldConsumers()

	// Add new consumer "a"
	reader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	reader.last.Store(time.Now().Add(-30 * time.Hour).UnixNano())
	cm.eventReaders["a"] = reader

	// Add new consumer "b"
	reader, err = newEventReader(cm.prov, "b", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["b"] = reader

	// Add new consumer "c"
	reader, err = newEventReader(cm.prov, "c", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	reader.last.Store(time.Now().Add(-25 * time.Hour).UnixNano())
	cm.eventReaders["c"] = reader

	// Delete a as it is too old but not b
	require.Equal(t, len(cm.eventReaders), 3)
	cm.CheckAndDeleteOldConsumers()
	require.Equal(t, len(cm.eventReaders), 1)

	keys := make([]string, 0, len(cm.eventReaders))
	for k := range cm.eventReaders {
		keys = append(keys, k)
	}
	require.Equal(t, keys, []string{"b"})

}

// fetchWithNewReaders fetches events for n new plugins at once, so each fetch adds an event reader to the map.
// Each plugin name is used by a single fetch. It returns a function that waits for the fetches and checks that none failed.
func fetchWithNewReaders(t *testing.T, cm *ConsumerManager, prefix string, n int, reset bool) func() {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := cm.FetchEventsPassive(&consumer.ConsumeParams{
				Model:       "binary",
				Name:        fmt.Sprintf("%s-%d", prefix, i),
				Version:     "1",
				RequireLive: true,
				Count:       1,
				Deadline:    1,
				Reset:       reset,
			})
			errs <- err
		}()
	}
	return func() {
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
	}
}

// runUntilDone calls fn repeatedly until wait returns.
func runUntilDone(fn func(), wait func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		wait()
	}()
	for {
		select {
		case <-done:
			return
		default:
			fn()
		}
	}
}

// The tests below exercise concurrent access to the event reader map. Run them with -race.

func TestCheckAndDeleteOldConsumersDuringFetch(t *testing.T) {
	cm := setupConsumerManager(t)
	wait := fetchWithNewReaders(t, cm, "plugin", 20, false)
	runUntilDone(cm.CheckAndDeleteOldConsumers, wait)
	// All readers were used just now, so none of them is old enough to delete.
	require.Len(t, cm.eventReaders, 20)
}

func TestResetDuringFetch(t *testing.T) {
	cm := setupConsumerManager(t)
	waitNew := fetchWithNewReaders(t, cm, "new", 20, false)
	waitReset := fetchWithNewReaders(t, cm, "reset", 20, true)
	waitNew()
	waitReset()
}

func TestStopDuringFetch(t *testing.T) {
	cm := setupConsumerManager(t)
	wait := fetchWithNewReaders(t, cm, "plugin", 20, false)
	runUntilDone(cm.Stop, wait)
}

// waitForPendingWriter waits until a goroutine is blocked waiting for the delete lock for writing.
func waitForPendingWriter(t *testing.T, cm *ConsumerManager) {
	deadline := time.Now().Add(5 * time.Second)
	for cm.consumersDeleteLock.TryRLock() {
		cm.consumersDeleteLock.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("no goroutine started waiting for the delete lock")
		}
		time.Sleep(time.Millisecond)
	}
}

// A fetch already holding the delete lock can use a reader after the old reader scan has picked it,
// so the cleanup must check again once it holds the lock.
func TestCheckAndDeleteOldConsumersKeepsReaderUsedAfterScan(t *testing.T) {
	cm := setupConsumerManager(t)
	reader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	reader.last.Store(time.Now().Add(-30 * time.Hour).UnixNano())
	cm.eventReaders["a"] = reader

	// Act as a fetch in progress, which holds the delete lock for reading.
	cm.consumersDeleteLock.RLock()
	done := make(chan struct{})
	go func() {
		cm.CheckAndDeleteOldConsumers()
		close(done)
	}()
	// The scan has found the idle reader and the cleanup now waits for the fetch to finish.
	waitForPendingWriter(t, cm)
	// The fetch uses the reader, as pull does.
	reader.markUsed()
	cm.consumersDeleteLock.RUnlock()
	<-done

	require.Same(t, reader, cm.eventReaders["a"], "reader used after the scan was deleted")
}

// A reader found by the scan may have been replaced, e.g. by a reset, before the delete lock is held.
// The replacement must stay in the map, otherwise it keeps running without being tracked.
func TestDeleteOldReadersSkipsReplacedReader(t *testing.T) {
	cm := setupConsumerManager(t)
	maxIdle := time.Duration(st.Events.OldConsumerGroupDroppedMinutes) * time.Minute
	oldReader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	oldReader.last.Store(time.Now().Add(-30 * time.Hour).UnixNano())
	newReader, err := newEventReader(cm.prov, "a", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	cm.eventReaders["a"] = newReader

	// "b" was found by the scan but removed before the delete lock was held.
	goneReader, err := newEventReader(cm.prov, "b", &consumer.ConsumeParams{IsTask: true}, time.Now())
	require.Nil(t, err)
	goneReader.last.Store(time.Now().Add(-30 * time.Hour).UnixNano())

	cm.deleteOldReaders(map[string]*eventReader{"a": oldReader, "b": goneReader}, maxIdle)

	require.Same(t, newReader, cm.eventReaders["a"], "replacement reader was removed")
	require.NotContains(t, cm.eventReaders, "b")
}

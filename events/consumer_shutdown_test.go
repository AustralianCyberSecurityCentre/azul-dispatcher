package events

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pipeline_dual"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pipeline_produce"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/provider"
	sarama_internals "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/provider/sarama_internals"
	st "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/settings"
)

type shutdownRoutine interface {
	StartRoutine(*sync.WaitGroup)
	Stop()
}

type shutdownProvider struct {
	provider.ProviderInterface
	consumer *shutdownConsumer
}

func (p shutdownProvider) CreateConsumer(_, _, _, _ string, _ provider.CreateConsumerOptions) (provider.ConsumerInterface, error) {
	return p.consumer, nil
}

type shutdownConsumer struct {
	provider.ConsumerInterface
	caughtUp bool
	polling  chan struct{}
	release  chan struct{}
	polls    atomic.Int32
	closes   atomic.Int32
}

func (c *shutdownConsumer) Poll() *sarama_internals.Message {
	// Let a caught-up consumer declare readiness before blocking its next poll.
	if c.polls.Add(1) == 1 && c.caughtUp {
		return nil
	}
	c.polling <- struct{}{}
	<-c.release
	return nil
}

func (c *shutdownConsumer) AreAllPartitionsCaughtUp() bool {
	return c.caughtUp
}

func (c *shutdownConsumer) Close() error {
	c.closes.Add(1)
	return nil
}

func TestConsumerRoutineShutdown(t *testing.T) {
	previousSources := st.Events.Sources
	st.Events.Sources = "sources: {}"
	t.Cleanup(func() { st.Events.Sources = previousSources })

	for _, worker := range []struct {
		name string
		make func(shutdownProvider) (shutdownRoutine, error)
	}{
		{"previously deleted", func(p shutdownProvider) (shutdownRoutine, error) {
			return pipeline_dual.NewFilterDeleted(p, nil)
		}},
		{"child events", func(p shutdownProvider) (shutdownRoutine, error) {
			return pipeline_produce.NewInjectChildEvents(p, nil)
		}},
	} {
		t.Run(worker.name, func(t *testing.T) {
			for _, scenario := range []struct {
				name     string
				start    bool
				caughtUp bool
			}{
				{"before start", false, false},
				{"before readiness", true, false},
				{"after readiness", true, true},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					consumer := &shutdownConsumer{
						caughtUp: scenario.caughtUp,
						polling:  make(chan struct{}, 1),
						release:  make(chan struct{}),
					}
					release := sync.OnceFunc(func() { close(consumer.release) })
					t.Cleanup(release)
					routine, err := worker.make(shutdownProvider{consumer: consumer})
					if err != nil {
						t.Fatal(err)
					}

					var ready sync.WaitGroup
					if scenario.start {
						routine.StartRoutine(&ready)
						waitForShutdownTest(t, consumer.polling, "consumer to enter Poll")
					}
					readiness := make(chan struct{})
					go func() {
						ready.Wait()
						close(readiness)
					}()
					if scenario.caughtUp {
						waitForShutdownTest(t, readiness, "startup readiness")
					}

					const callers = 4
					stopped := make(chan struct{}, callers)
					for range callers {
						go func() {
							routine.Stop()
							stopped <- struct{}{}
						}()
					}
					if scenario.start {
						select {
						case <-stopped:
							t.Fatal("Stop returned while Poll was blocked")
						case <-time.After(25 * time.Millisecond):
						}
						release()
					}
					for range callers {
						waitForShutdownTest(t, stopped, "Stop to return")
						if got := consumer.closes.Load(); got != 1 {
							t.Fatalf("consumer Close calls after Stop returned = %d, want 1", got)
						}
					}
					waitForShutdownTest(t, readiness, "startup waiter to finish")
				})
			}
		})
	}
}

func waitForShutdownTest(t *testing.T, done <-chan struct{}, action string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", action)
	}
}

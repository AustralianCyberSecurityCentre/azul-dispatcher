package manager

import (
	"context"
	"sync"
	"time"

	"github.com/AustralianCyberSecurityCentre/azul-bedrock/v13/gosrc/models"
	"github.com/AustralianCyberSecurityCentre/azul-bedrock/v13/gosrc/msginflight"
	bedSet "github.com/AustralianCyberSecurityCentre/azul-bedrock/v13/gosrc/settings"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/consumer"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pauser"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/pipeline"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/provider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/kvprovider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/prom"
	st "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/settings"
)

var LastDeleteRequestTime time.Time
var deleteAllPluginsLock sync.Mutex

// ConsumerManager represents all Kafka interaction objects and supporting properties.
//
// eventReaders is changed with consumersKeyCreateLock held for writing to add a reader,
// or with consumersDeleteLock held for writing to remove readers.
// Read it with both locks held for reading; see readEventReaders.
type ConsumerManager struct {
	prov                   provider.ProviderInterface
	eventReaders           map[string]*eventReader
	consumersKeyCreateLock sync.RWMutex
	consumersDeleteLock    sync.RWMutex
	passiveMessagePipeline *pipeline.ConsumePipeline
	activeMessagePipeline  *pipeline.ConsumePipeline
	kvstore                *kvprovider.KVMulti
}

type FetchEvents func(query *consumer.ConsumeParams) ([]*msginflight.MsgInFlight, *models.EventResponseInfo, error)

// NewConsumerManager returns a new instance of consumer manager that should be long-lived.
func NewConsumerManager(prov provider.ProviderInterface, passivePipeline *pipeline.ConsumePipeline, activePipeline *pipeline.ConsumePipeline, kvstore *kvprovider.KVMulti) *ConsumerManager {
	m := ConsumerManager{
		prov:                   prov,
		eventReaders:           make(map[string]*eventReader),
		passiveMessagePipeline: passivePipeline,
		activeMessagePipeline:  activePipeline,
		kvstore:                kvstore,
	}
	return &m
}

// Actively consuming events, means consumers may publish events derived from consumed events.
func (m *ConsumerManager) FetchEventsActive(p *consumer.ConsumeParams) ([]*msginflight.MsgInFlight, *models.EventResponseInfo, error) {
	return m.fetchEvents(m.activeMessagePipeline, p)
}

// Passively consuming events, means consumers do not publish events derived from consumed events.
func (m *ConsumerManager) FetchEventsPassive(p *consumer.ConsumeParams) ([]*msginflight.MsgInFlight, *models.EventResponseInfo, error) {
	return m.fetchEvents(m.passiveMessagePipeline, p)
}

// Only set pause time if it's a plugin and it's not paused because otherwise setting the time could cause
// new non-plugin consumers to skip topics ahead.
func (m *ConsumerManager) getLastPauseTimeAndDeletePluginConsumers(p *consumer.ConsumeParams) (bool, time.Time, error) {
	// If the process isn't a task it's not a plugin subscription so ignore pause time.
	if !p.IsTask {
		return false, time.Time{}, nil
	}
	isPluginProcessingPaused, err := pauser.IsPluginProcessingPaused(context.Background(), m.kvstore)
	if err != nil {
		bedSet.Logger.Err(err).Msg("Failed to check if plugin processing was paused when fetching events.")
		return false, time.Time{}, err
	}

	if !isPluginProcessingPaused {
		lastPauseTime, err := pauser.WhenWasLastPause(context.Background(), m.kvstore)
		return false, lastPauseTime, err
	}

	// Plugin processing is paused, now clear plugin consumers if there are still any remaining.
	if time.Since(LastDeleteRequestTime) > pauser.TIME_BETWEEN_REDIS_UPDATES {
		deleteAllPluginsLock.Lock()
		defer deleteAllPluginsLock.Unlock()
		// If condition still met after acquiring lock
		if time.Since(LastDeleteRequestTime) > pauser.TIME_BETWEEN_REDIS_UPDATES {
			LastDeleteRequestTime = time.Now()
			m.DeleteAllPluginEventReaders()
		}
	}
	return true, time.Time{}, err
}

// FetchEvents will return a set of events for the specified plugin, applying any supplied filters.
func (m *ConsumerManager) fetchEvents(messagePipeline *pipeline.ConsumePipeline, p *consumer.ConsumeParams) ([]*msginflight.MsgInFlight, *models.EventResponseInfo, error) {
	bedSet.Logger.Trace().Str("name", p.Name).Str("version", p.Version).Bool("isTask", p.IsTask).Str("entityType", p.Model.Str()).
		Msg("fetch events")

	// Prevent plugin messages being read if a pause is in place.
	isPaused, lastPauseTime, err := m.getLastPauseTimeAndDeletePluginConsumers(p)
	if err != nil {
		return []*msginflight.MsgInFlight{}, nil, err
	} else if isPaused {
		// No messages available as plugin is paused.
		return []*msginflight.MsgInFlight{}, &models.EventResponseInfo{Ready: false, Paused: true}, nil
	}

	// If reset == true, we delete the associated EventReader and let it be re-constructed when getEventReader calls newEventReader
	if p.Reset {
		err = m.removeEventReader(p)
		if err != nil {
			return []*msginflight.MsgInFlight{}, nil, err
		}
	}

	// Prevent the deletion of consumers until all event collection stops.
	m.consumersDeleteLock.RLock()
	defer m.consumersDeleteLock.RUnlock()

	prom.EventsConsumeRequests.WithLabelValues(p.Name, p.Model.Str()).Inc()

	c, err := m.getEventReader(p, lastPauseTime)

	if err != nil {
		return []*msginflight.MsgInFlight{}, nil, err
	}
	events, info := c.pull(messagePipeline, p)
	prom.EventsConsumeFetched.WithLabelValues(p.Name, p.Model.Str()).Add(float64(len(events)))
	return events, info, nil
}

// getEventReader will return the eventReader for the specified plugin, creating if it doesn't exist.
func (m *ConsumerManager) getEventReader(p *consumer.ConsumeParams, lastPauseTime time.Time) (*eventReader, error) {
	pluginKey := p.GenerateKafkaPluginKey()
	// obtain a read lock before obtaining an existing consumer
	m.consumersKeyCreateLock.RLock()
	c := m.eventReaders[pluginKey]
	m.consumersKeyCreateLock.RUnlock()
	if c != nil {
		bedSet.Logger.Trace().Str("name", p.Name).Str("version", p.Version).Str("entityType", p.Model.Str()).
			Msg("loaded existing event reader, first try")
		return c, nil
	}

	// consumer not exists so grab lock for creating the consumer
	m.consumersKeyCreateLock.Lock()
	defer m.consumersKeyCreateLock.Unlock()

	// check if the consumer was created before we got the lock
	c = m.eventReaders[pluginKey]
	if c != nil {
		bedSet.Logger.Trace().Str("name", p.Name).Str("version", p.Version).Str("entityType", p.Model.Str()).
			Msg("loaded existing event reader, second try")
		return c, nil
	}
	// consumer does not yet exist so we create it now
	// check if we can limit the topic subscription to just those entities with 'data'

	c, err := newEventReader(m.prov, pluginKey, p, lastPauseTime)
	if err != nil {
		return nil, err
	}
	m.eventReaders[pluginKey] = c
	bedSet.Logger.Trace().Str("name", p.Name).Str("version", p.Version).Str("entityType", p.Model.Str()).
		Msg("created new event reader")
	return c, nil
}

func (m *ConsumerManager) StartPeriodicCheckAndDeleteOldConsumers(ctx context.Context) {
	go func(ctx context.Context) {
		ticker := time.NewTicker(time.Duration(st.Events.OldConsumerGroupDropperCheckFrequencyMinutes) * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				bedSet.Logger.Info().Msg("Shutting down periodic check and delete of old consumer groups")
				return
			case <-ticker.C:
				m.CheckAndDeleteOldConsumers()
			}
		}
	}(ctx)
}

// readEventReaders calls fn for each event reader while no reader can be added or removed.
// Fetches that are already running continue, since they also hold the delete lock for reading.
func (m *ConsumerManager) readEventReaders(fn func(name string, reader *eventReader)) {
	m.consumersDeleteLock.RLock()
	defer m.consumersDeleteLock.RUnlock()
	m.consumersKeyCreateLock.RLock()
	defer m.consumersKeyCreateLock.RUnlock()
	for name, reader := range m.eventReaders {
		fn(name, reader)
	}
}

// Check for old consumers that haven't consumed any events in 24 hours and drop those consumer groups.
func (m *ConsumerManager) CheckAndDeleteOldConsumers() {
	maxIdle := time.Duration(st.Events.OldConsumerGroupDroppedMinutes) * time.Minute
	oldReaders := map[string]*eventReader{}
	// Find all the old consumers
	m.readEventReaders(func(name string, eventReader *eventReader) {
		if eventReader.idleFor() > maxIdle {
			oldReaders[name] = eventReader
		}
	})
	// Don't lock consumers for deletion if there is nothing to do.
	if len(oldReaders) == 0 {
		return
	}
	m.deleteOldReaders(oldReaders, maxIdle)
}

// deleteOldReaders stops and removes the given readers that are still in the map and still idle.
// The map can change after the readers were found and before the delete lock is held: a fetch
// can use a reader, or a reset can replace it with a new one, which must keep running.
func (m *ConsumerManager) deleteOldReaders(oldReaders map[string]*eventReader, maxIdle time.Duration) {
	m.consumersDeleteLock.Lock()
	defer m.consumersDeleteLock.Unlock()
	for name, eventReader := range oldReaders {
		if m.eventReaders[name] != eventReader || eventReader.idleFor() <= maxIdle {
			continue
		}
		eventReader.Stop()
		delete(m.eventReaders, name)
		bedSet.Logger.Warn().Str("consumer", name).Msg("Closing un-used consumer that hasn't been used in a long time.")
	}
}

// Remove an EventReader and all associated ConsumerGroups
func (m *ConsumerManager) removeEventReader(p *consumer.ConsumeParams) error {
	var err error
	pluginKey := p.GenerateKafkaPluginKey()

	// Delete our local event reader and reset ConsumerGroup offsets on the remote
	m.consumersDeleteLock.Lock()
	defer m.consumersDeleteLock.Unlock()

	oldReader, ok := m.eventReaders[pluginKey]
	if !ok {
		bedSet.Logger.Warn().Str("consumer", pluginKey).Msg("Consumer not found, unable to delete.")
		return err
	}

	oldReader.Stop()
	for _, sub := range oldReader.subscriptions {
		// delete ConsumerGroups on KafkaServer
		err = m.prov.DeleteConsumer(sub.group)
		if err != nil {
			bedSet.Logger.Error().Str("consumer", pluginKey).Msg("Failed to delete consumer group")
		}
	}
	delete(m.eventReaders, pluginKey)
	bedSet.Logger.Warn().Str("consumer", pluginKey).Msg("Closing consumer due to deletion request.")

	return err
}

func (m *ConsumerManager) DeleteAllPluginEventReaders() {
	m.consumersDeleteLock.Lock()
	defer m.consumersDeleteLock.Unlock()
	survivingReaders := map[string]*eventReader{}
	for name, eventReader := range m.eventReaders {
		// If the eventreader has IsTask true it's a plugin and should be removed.
		if eventReader.FetchEventsParams.IsTask {
			eventReader.Stop()
			for _, sub := range eventReader.subscriptions {
				// delete ConsumerGroups on KafkaServer
				err := m.prov.DeleteConsumer(sub.group)
				if err != nil {
					bedSet.Logger.Error().Str("consumer", eventReader.pluginKey).Msg("Failed to delete consumer group")
				}
			}
		} else {
			survivingReaders[name] = eventReader
		}
	}
	m.eventReaders = survivingReaders
}

// Stop closes the Kafka consumers of all event readers.
// It does not wait for fetches that are still running.
func (m *ConsumerManager) Stop() {
	m.readEventReaders(func(name string, reader *eventReader) {
		bedSet.Logger.Info().Str("consumer", name).Msg("closing consumer")
		reader.Stop()
	})
}

package tenant

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/example/multi-tenant-messaging-go/internal/rabbit"
	"github.com/example/multi-tenant-messaging-go/internal/storage"
)

type Consumer struct {
	tenantID   string
	queue      string
	consumerTag string
	cancel     chan struct{}
	workers    int64

	ch         *amqp.Channel
	wg         sync.WaitGroup
}

type Manager struct {
	mu       sync.RWMutex
	clients  map[string]*Consumer
	rmq      *rabbit.Client
	store    *storage.Store
	defaultWorkers int
}

var (
	queueDepthGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tenant_queue_depth",
		Help: "Approx queue depth per tenant",
	}, []string{"tenant_id"})
	workerGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tenant_workers",
		Help: "Workers per tenant",
	}, []string{"tenant_id"})
	processedCounter = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "messages_processed_total",
		Help: "Messages processed",
	}, []string{"tenant_id"})
)

func NewManager(rmq *rabbit.Client, store *storage.Store, defaultWorkers int) *Manager {
	return &Manager{
		clients: make(map[string]*Consumer),
		rmq: rmq,
		store: store,
		defaultWorkers: defaultWorkers,
	}
}

func (m *Manager) CreateTenant(ctx context.Context, tenantID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.clients[tenantID]; ok {
		return nil
	}
	ch, err := m.rmq.Channel()
	if err != nil {
		return err
	}
	queue, err := rabbit.EnsureTenantQueues(ch, tenantID)
	if err != nil {
		return err
	}
	if err := m.store.CreateTenantPartition(ctx, tenantID); err != nil {
		return err
	}

	c := &Consumer{
		tenantID: tenantID,
		queue: queue,
		cancel: make(chan struct{}),
		workers: int64(m.defaultWorkers),
		ch: ch,
		consumerTag: fmt.Sprintf("tenant-%s-%d", tenantID, time.Now().UnixNano()),
	}
	m.clients[tenantID] = c
	workerGauge.WithLabelValues(tenantID).Set(float64(c.workers))
	go c.run(ctx, m.store)
	return nil
}

func (m *Manager) DeleteTenant(ctx context.Context, tenantID string) error {
	m.mu.Lock()
	c, ok := m.clients[tenantID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	delete(m.clients, tenantID)
	m.mu.Unlock()

	close(c.cancel)
	c.wg.Wait()
	if err := rabbit.DeleteTenantQueues(c.ch, tenantID); err != nil {
		log.Println("delete queues:", err)
	}
	_ = c.ch.Close()
	if err := m.store.DropTenantPartition(ctx, tenantID); err != nil {
		log.Println("drop partition:", err)
	}
	queueDepthGauge.DeleteLabelValues(tenantID)
	workerGauge.DeleteLabelValues(tenantID)
	return nil
}

func (m *Manager) SetWorkers(tenantID string, workers int) error {
	m.mu.RLock()
	c, ok := m.clients[tenantID]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("tenant not found")
	}
	if workers < 1 {
		workers = 1
	}
	c.setWorkers(workers)
	workerGauge.WithLabelValues(tenantID).Set(float64(workers))
	return nil
}

func (c *Consumer) setWorkers(n int) {
	c.workers = int64(n)
}

func (c *Consumer) run(ctx context.Context, store *storage.Store) {
	deliveries, err := c.ch.Consume(
		c.queue,
		c.consumerTag,
		false, 
		false, false, false, nil,
	)
	if err != nil {
		log.Println("consume:", err)
		return
	}

	// dispatcher
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		sem := make(chan struct{}, c.workers)
		for {
			select {
			case d, ok := <-deliveries:
				if !ok {
					return
				}
				sem <- struct{}{} 
				c.wg.Add(1)
				go func(d amqp.Delivery) {
					defer func(){ <-sem; c.wg.Done() }()
					c.processOne(ctx, store, d)
				}(d)
			case <-c.cancel:
				return
			}
		}
	}()
}

func (c *Consumer) processOne(ctx context.Context, store *storage.Store, d amqp.Delivery) {
	type payloadObj struct {
		Data json.RawMessage `json:"data"`
	}
	var obj payloadObj
	if err := json.Unmarshal(d.Body, &obj); err != nil {
		_ = d.Nack(false, false)
		return
	}

	id := uuid.NewString()
	if err := store.InsertMessage(ctx, c.tenantID, id, obj.Data); err != nil {
		_ = d.Nack(false, true) 
		return
	}
	_ = d.Ack(false)
	processedCounter.WithLabelValues(c.tenantID).Inc()
}

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"
)

// OrderEvent is the small JSON message sent to Event Hubs for Stream Analytics.
// Field names are lowercase for orderid/customerid to match the analytics query
// and the Cosmos DB documents.
type OrderEvent struct {
	EventType  string    `json:"eventType"` // "placed" or "completed"
	OrderID    string    `json:"orderid"`
	CustomerID string    `json:"customerid"`
	Total      float64   `json:"total"`
	ItemCount  int       `json:"itemCount"`
	EventTime  time.Time `json:"eventTime"`
}

var eventProducer *azeventhubs.ProducerClient

// initEvents creates the Event Hubs producer from EH_HOST, EH_NAME and
// EH_SENDER_KEY. If any are missing, analytics events are simply disabled so the
// service still runs (for example on a laptop with no Event Hub).
func initEvents() {
	host := os.Getenv("EH_HOST")
	name := os.Getenv("EH_NAME")
	key := os.Getenv("EH_SENDER_KEY")
	if host == "" || name == "" || key == "" {
		log.Printf("Event Hubs not configured (EH_HOST, EH_NAME, EH_SENDER_KEY); analytics events disabled")
		return
	}

	connStr := fmt.Sprintf(
		"Endpoint=sb://%s/;SharedAccessKeyName=sender;SharedAccessKey=%s;EntityPath=%s",
		host, key, name,
	)
	producer, err := azeventhubs.NewProducerClientFromConnectionString(connStr, "", nil)
	if err != nil {
		log.Printf("failed to create Event Hubs producer, analytics events disabled: %v", err)
		return
	}
	eventProducer = producer
	log.Printf("Event Hubs producer ready for hub %s", name)
}

func orderTotals(items []Item) (float64, int) {
	var total float64
	var count int
	for _, it := range items {
		total += it.Price * float64(it.Quantity)
		count += it.Quantity
	}
	return total, count
}

func newPlacedEvent(o Order) OrderEvent {
	total, count := orderTotals(o.Items)
	eventTime := time.Now().UTC()
	if o.PlacedAt != nil {
		eventTime = *o.PlacedAt
	}
	return OrderEvent{
		EventType:  "placed",
		OrderID:    o.OrderID,
		CustomerID: o.CustomerID,
		Total:      total,
		ItemCount:  count,
		EventTime:  eventTime,
	}
}

func newCompletedEvent(o Order) OrderEvent {
	total, count := orderTotals(o.Items)
	eventTime := time.Now().UTC()
	if o.CompletedAt != nil {
		eventTime = *o.CompletedAt
	}
	return OrderEvent{
		EventType:  "completed",
		OrderID:    o.OrderID,
		CustomerID: o.CustomerID,
		Total:      total,
		ItemCount:  count,
		EventTime:  eventTime,
	}
}

// sendEvent publishes one event. It never returns an error: Cosmos DB is the
// system of record, so a failed analytics event is logged and the order flow
// carries on.
func sendEvent(ev OrderEvent) {
	if eventProducer == nil {
		return
	}

	body, err := json.Marshal(ev)
	if err != nil {
		log.Printf("analytics event: failed to marshal %s event for order %s: %v", ev.EventType, ev.OrderID, err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	batch, err := eventProducer.NewEventDataBatch(ctx, nil)
	if err != nil {
		log.Printf("analytics event: failed to create batch for order %s: %v", ev.OrderID, err)
		return
	}
	if err := batch.AddEventData(&azeventhubs.EventData{Body: body}, nil); err != nil {
		log.Printf("analytics event: failed to add event for order %s: %v", ev.OrderID, err)
		return
	}
	if err := eventProducer.SendEventDataBatch(ctx, batch, nil); err != nil {
		log.Printf("analytics event: failed to send %s event for order %s: %v", ev.EventType, ev.OrderID, err)
		return
	}

	log.Printf("analytics event sent: %s order %s", ev.EventType, ev.OrderID)
}

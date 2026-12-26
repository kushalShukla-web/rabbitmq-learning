package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	rabbitmq    = "amqp://guest:guest@localhost:5672"
	exchange    = "orders.exchange"
	routingKey  = "order.created"
	routingKey2 = "order.created2"
)

type Order struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	Status     string  `json:"status"`
}

func main() {
	conn, err := amqp.Dial(rabbitmq) // we are trying to stablish connection here.
	if err != nil {
		log.Fatalf("Failed to connect %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to create channel: %v", err)
	}
	defer ch.Close()
	err = ch.ExchangeDeclare(exchange, "direct", true, false,
		false,
		false,
		nil) // here exchange could be anytype but we are choosing for now direct
	// its like one to one.
	// 	1. true – Durable: Exchange survives RabbitMQ restart.
	// 2. false – Auto-delete: Don't automatically delete the exchange when its last queue binding is removed.
	// 3. false – Internal: Allow applications to publish directly to this exchange.
	// 4. false – No-wait: Wait for RabbitMQ to confirm the declaration.
	// 5. nil – Arguments: No additional configuration.
	if err != nil {
		log.Fatalf("Failed to declare exchange: %v", err)
	}

	order := Order{
		OrderID:    "ORD-101",
		CustomerID: "CUST-101",
		Amount:     2500,
		Status:     "created",
	}
	order2 := Order{
		OrderID:    "ORD-102",
		CustomerID: "CUST-102",
		Amount:     2505,
		Status:     "created",
	}
	body, err := json.Marshal(order)
	if err != nil {
		log.Fatalf("Failed to marshal order: %v", err)
	}
	body2, err := json.Marshal(order2)
	if err != nil {
		log.Fatalf("Failed to marshal JSON: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = ch.PublishWithContext(
		ctx,
		exchange,
		routingKey, // scene smjh yha pe tune routing key define kiya hai aur queue jo hai vo is routing key se bind hai consumer
		// side pe. you will send data to this routing key and queue will gather this data from this
		true, // mandatory: If no queue is bound to this exchange with the given routing key,
		// RabbitMQ returns the message to the producer instead of silently discarding it.
		false, // immediate: This feature is deprecated and not supported by RabbitMQ.
		// Keep it false; RabbitMQ will use normal message delivery.
		amqp.Publishing{
			ContentType:  "application/json", // Tells the consumer that the message body is JSON.
			Body:         body,               // Actual JSON payload being sent.
			DeliveryMode: amqp.Persistent,    // Marks the message as persistent so RabbitMQ can
			// store it on disk when routed to a durable queue.
		},
	)
	if err != nil {
		log.Fatalf("Failed to publish: %v", err)
	}
	err = ch.PublishWithContext(
		ctx,
		exchange,
		routingKey2,
		true,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         body2,
			DeliveryMode: amqp.Persistent,
		},
	)
	if err != nil {
		log.Fatalf("Failed to publish: %v", err)
	}

	log.Printf("Order published successfully: %s", body)

}

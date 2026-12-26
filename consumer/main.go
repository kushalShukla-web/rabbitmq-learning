package main

import (
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatalf("Connection failed: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Channel creation failed: %v", err)
	}
	defer ch.Close()
	queue1, err := ch.QueueDeclare(
		"orders.queue",
		true,
		false,
		false,
		false,
		nil,
	)

	if err != nil {
		log.Fatalf("Queue declaration failed: %v", err)
	}

	queue2, err := ch.QueueDeclare(
		"orders.queue2",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Queue declaration failed: %v", err)
	}

	err = ch.QueueBind(
		queue1.Name,
		"order.created",
		"orders.exchange",
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Queue binding failed: %v", err)
	}

	err = ch.QueueBind(
		queue2.Name,
		"order.created2",
		"orders.exchange",
		false,
		nil,
	)

	if err != nil {
		log.Fatalf("Queue binding failed: %v", err)
	}

	ch.Qos(1, 0, false)
	msgs, err := ch.Consume(
		queue1.Name,
		"",
		false, // here if its true means that  the queue has acknowledge the data even though the application did't recieved
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Consumer creation failed: %v", err)
	}
	msgs2, err := ch.Consume(
		queue2.Name,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("Consumer creation failed: %v", err)
	}

	// 	1. autoAck
	// - true: RabbitMQ considers the message delivered and acknowledged immediately. Your application doesn't need to call Ack().
	// - false: RabbitMQ waits for your application to call msg.Ack(false) after processing.
	// Example: If your application crashes before processing:
	// - true → Message is lost.
	// - false → Message can be redelivered.
	// 2. exclusive
	// - true: Only this consumer can consume from this queue. Another consumer trying to consume will get an error.
	// - false: Multiple consumers can consume from this queue.
	// 3. noLocal
	// - true: Don't deliver messages published on this same connection to this consumer.
	// - false: No such restriction.
	// Note: RabbitMQ currently doesn't support this feature; leave it false.

	// 4. noWait
	// - true: Don't wait for RabbitMQ to confirm consumer registration. Errors may not be reported immediately.
	// - false: Wait for RabbitMQ's confirmation.
	// 5. args (nil)

	// Extra configuration for the consumer, such as supported extensions. nil means no extra configuration.
	forever := make(chan struct{})

	log.Println("Waiting for orders...")
	go func() {
		for msg := range msgs {
			log.Printf("Received message: %s", msg.Body)
			if err := msg.Ack(false); err != nil {
				log.Printf("Acknowledgement failed: %v", err)
			}
			// so here if you comment out the above code like Ack wala code then in that case.
			// 1. RabbitMQ delivers the message to the consumer.
			// 2. Consumer receives the message.
			// 3. Consumer crashes before sending ACK.
			// 4. RabbitMQ detects the connection/channel closure.
			// 5. RabbitMQ puts the unacknowledged message back into the queue.
			// 6. Another consumer can receive it again.
		}
	}()
	go func() {
		for msg := range msgs2 {
			log.Printf("Received message: %s", msg.Body)
			if err := msg.Ack(false); err != nil {
				log.Printf("Acknowledgement failed: %v", err)
			}
		}
	}()
	<-forever
}

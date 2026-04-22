package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"kate/services/jobs"
	"kate/services/worker/internal/rabbit"
	"kate/services/worker/internal/store"

	amqp "github.com/rabbitmq/amqp091-go"
)

const maxAttempts = 3

func processTask(job jobs.TaskJob) error {
	time.Sleep(2 * time.Second)
	return nil
}

func publishJob(ch *amqp.Channel, queue string, job jobs.TaskJob) error {
	body, _ := json.Marshal(job)
	return ch.PublishWithContext(
		context.Background(),
		"",
		queue,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
}

func main() {
	rabbitURL := os.Getenv("RABBIT_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
	}

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("rabbit connect error: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("channel error: %v", err)
	}
	defer ch.Close()

	if err := rabbit.DeclareQueues(ch); err != nil {
		log.Fatalf("queue declare error: %v", err)
	}

	if err := ch.Qos(1, 0, false); err != nil {
		log.Fatalf("qos error: %v", err)
	}

	msgs, err := ch.Consume("task_jobs", "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume error: %v", err)
	}

	processed := store.NewProcessedStore()
	log.Println("worker started, waiting for jobs...")

	for d := range msgs {
		var job jobs.TaskJob
		if err := json.Unmarshal(d.Body, &job); err != nil {
			log.Printf("bad message: %v", err)
			d.Ack(false)
			continue
		}

		// Идемпотентность
		if processed.Exists(job.MessageID) {
			log.Printf("duplicate message %s, ack", job.MessageID)
			d.Ack(false)
			continue
		}

		log.Printf("processing job: task_id=%s attempt=%d", job.TaskID, job.Attempt)

		if err := processTask(job); err != nil {
			job.Attempt++
			if job.Attempt <= maxAttempts {
				// Retry
				if err := publishJob(ch, "task_jobs", job); err != nil {
					log.Printf("retry publish error: %v", err)
				}
				log.Printf("retry scheduled: task_id=%s attempt=%d", job.TaskID, job.Attempt)
			} else {
				// В DLQ
				if err := publishJob(ch, "task_jobs_dlq", job); err != nil {
					log.Printf("dlq publish error: %v", err)
				}
				log.Printf("sent to DLQ: task_id=%s", job.TaskID)
			}
			d.Ack(false)
			continue
		}

		// Успех
		processed.MarkDone(job.MessageID)
		d.Ack(false)
		log.Printf("job completed: task_id=%s", job.TaskID)
	}
}

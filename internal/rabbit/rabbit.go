package rabbit

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Client struct {
	conn *amqp.Connection
}

func Dial(url string) (*Client, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn}, nil
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) Channel() (*amqp.Channel, error) {
	return c.conn.Channel()
}

func EnsureTenantQueues(ch *amqp.Channel, tenantID string) (string, error) {
	mainQ := fmt.Sprintf("tenant_%s_queue", tenantID)
	dlx := fmt.Sprintf("tenant_%s_dlx", tenantID)
	dlq := fmt.Sprintf("tenant_%s_dlq", tenantID)

	if err := ch.ExchangeDeclare(dlx, "direct", true, false, false, false, nil); err != nil {
		return "", err
	}
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		return "", err
	}
	if err := ch.QueueBind(dlq, "dlq", dlx, false, nil); err != nil {
		return "", err
	}

	args := amqp.Table{
		"x-dead-letter-exchange": dlx,
		"x-dead-letter-routing-key": "dlq",
	}

	if _, err := ch.QueueDeclare(mainQ, true, false, false, false, args); err != nil {
		return "", err
	}
	return mainQ, nil
}

func DeleteTenantQueues(ch *amqp.Channel, tenantID string) error {
	mainQ := fmt.Sprintf("tenant_%s_queue", tenantID)
	dlx := fmt.Sprintf("tenant_%s_dlx", tenantID)
	dlq := fmt.Sprintf("tenant_%s_dlq", tenantID)

	if _, err := ch.QueueDelete(mainQ, false, false, false); err != nil {
		return err
	}
	if _, err := ch.QueueDelete(dlq, false, false, false); err != nil {
		return err
	}
	if err := ch.ExchangeDelete(dlx, false, false); err != nil {
		return err
	}
	return nil
}

func PublishJSON(ch *amqp.Channel, queue string, body []byte) error {
	return ch.PublishWithContext(context.Background(), "", queue, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
		Timestamp:   time.Now(),
	})
}

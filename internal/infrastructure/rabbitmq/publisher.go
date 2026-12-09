package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/petretiandrea/outbox-go/pkg/outbox"
	outboxamqp "github.com/petretiandrea/outbox-go/pkg/outbox/amqp"
)

var (
	ErrPublishNack       = errors.New("rabbitmq broker negatively acknowledged publication")
	ErrUnroutableMessage = errors.New("rabbitmq publication was returned as unroutable")
	ErrConfirmClosed     = errors.New("rabbitmq publisher confirm stream closed")
	ErrReturnClosed      = errors.New("rabbitmq publisher return stream closed")
	ErrNotConnected      = errors.New("rabbitmq publisher is not connected")
)

// amqpChannel is kept small so confirm and return handling can be tested without
// a broker. *amqp.Channel implements it.
type amqpChannel interface {
	Confirm(noWait bool) error
	NotifyPublish(confirm chan amqp.Confirmation) chan amqp.Confirmation
	NotifyReturn(returned chan amqp.Return) chan amqp.Return
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	Close() error
}

type amqpConnection interface {
	Close() error
}

type PublisherConfig struct {
	URL          string
	Exchange     string
	RoutingKey   string
	ContentType  string
	DeliveryMode uint8
	Mandatory    bool
	Immediate    bool
}

// session is one AMQP connection with a channel in confirm mode.
type session struct {
	connection amqpConnection
	channel    amqpChannel
	confirms   <-chan amqp.Confirmation
	returns    <-chan amqp.Return
}

type Publisher struct {
	// dial opens a fresh session. It is used to reconnect after the connection
	// or channel was lost; nil disables reconnection.
	dial         func() (*session, error)
	connection   amqpConnection
	channel      amqpChannel
	confirms     <-chan amqp.Confirmation
	returns      <-chan amqp.Return
	exchange     string
	routingKey   string
	contentType  string
	deliveryMode uint8
	mandatory    bool
	immediate    bool
	mu           sync.Mutex
}

func NewPublisher(config PublisherConfig) (*Publisher, error) {
	if strings.TrimSpace(config.URL) == "" {
		return nil, errors.New("rabbitmq publisher requires a url")
	}
	if strings.TrimSpace(config.RoutingKey) == "" {
		return nil, errors.New("rabbitmq publisher requires a routing key")
	}
	if config.DeliveryMode != 0 && config.DeliveryMode != outboxamqp.PersistentDeliveryMode {
		return nil, fmt.Errorf("rabbitmq publisher requires persistent delivery mode %d", outboxamqp.PersistentDeliveryMode)
	}

	contentType := strings.TrimSpace(config.ContentType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	deliveryMode := config.DeliveryMode
	if deliveryMode == 0 {
		deliveryMode = outboxamqp.PersistentDeliveryMode
	}

	publisher := &Publisher{
		dial:         func() (*session, error) { return dialSession(config.URL) },
		exchange:     config.Exchange,
		routingKey:   config.RoutingKey,
		contentType:  contentType,
		deliveryMode: deliveryMode,
		// Mandatory routing is not optional: an unroutable message must fail the
		// publish so the outbox source will retain it for retry/remediation.
		mandatory: true,
		immediate: config.Immediate,
	}

	// Connect eagerly so a wrong URL fails fast at startup.
	if err := publisher.connect(); err != nil {
		return nil, err
	}

	return publisher, nil
}

func dialSession(url string) (*session, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("enable rabbitmq publisher confirms: %w", err)
	}

	// Notifications are registered once per session and consumed while holding
	// the publisher mutex. This serializes publications, making a returned
	// message unambiguous.
	return &session{
		connection: conn,
		channel:    ch,
		confirms:   ch.NotifyPublish(make(chan amqp.Confirmation, 1)),
		returns:    ch.NotifyReturn(make(chan amqp.Return, 1)),
	}, nil
}

// connect opens a session if none is active. The caller must hold p.mu, or be
// the constructor.
func (p *Publisher) connect() error {
	if p.channel != nil {
		return nil
	}
	if p.dial == nil {
		return ErrNotConnected
	}

	s, err := p.dial()
	if err != nil {
		return fmt.Errorf("connect to rabbitmq: %w", err)
	}
	p.connection, p.channel, p.confirms, p.returns = s.connection, s.channel, s.confirms, s.returns

	return nil
}

// disconnect drops the current session so the next publication reconnects. The
// caller must hold p.mu. Without a dial function the session is kept.
func (p *Publisher) disconnect() {
	if p.dial == nil {
		return
	}
	if p.channel != nil {
		_ = p.channel.Close()
	}
	if p.connection != nil {
		_ = p.connection.Close()
	}
	p.connection, p.channel, p.confirms, p.returns = nil, nil, nil, nil
}

// sessionBroken reports whether err means the connection or channel can no
// longer be trusted. A nack or an unroutable return leaves the channel healthy.
func sessionBroken(err error) bool {
	return !errors.Is(err, ErrPublishNack) && !errors.Is(err, ErrUnroutableMessage)
}

func (p *Publisher) Publish(ctx context.Context, messages ...outbox.Message) error {
	if len(messages) == 0 {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// A closed connection or channel is never repaired by amqp091, so a
	// long-lived publisher must open a new one itself.
	if err := p.connect(); err != nil {
		return err
	}

	for _, message := range messages {
		publishing, err := outboxamqp.NewPublishing(message, outboxamqp.PublishingConfig{
			ContentType:  p.contentType,
			DeliveryMode: p.deliveryMode,
		})
		if err != nil {
			return err
		}

		if err := p.channel.PublishWithContext(
			ctx,
			p.exchange,
			p.routingKey,
			p.mandatory,
			p.immediate,
			publishing,
		); err != nil {
			p.disconnect()
			return err
		}

		if err := p.awaitConfirmation(ctx); err != nil {
			if sessionBroken(err) {
				p.disconnect()
			}
			return fmt.Errorf("confirm rabbitmq publication %q: %w", message.ID, err)
		}
	}

	return nil
}

func (p *Publisher) awaitConfirmation(ctx context.Context) error {
	select {
	case returned, ok := <-p.returns:
		if !ok {
			return ErrReturnClosed
		}
		return fmt.Errorf("%w: reply code %d (%s), exchange %q, routing key %q", ErrUnroutableMessage, returned.ReplyCode, returned.ReplyText, returned.Exchange, returned.RoutingKey)
	case confirmation, ok := <-p.confirms:
		if !ok {
			return ErrConfirmClosed
		}
		if !confirmation.Ack {
			return ErrPublishNack
		}

		// RabbitMQ sends basic.return before the confirm for an unroutable
		// mandatory publication. Prefer that failure even when both buffered
		// notifications are already ready.
		select {
		case returned, ok := <-p.returns:
			if !ok {
				return ErrReturnClosed
			}
			return fmt.Errorf("%w: reply code %d (%s), exchange %q, routing key %q", ErrUnroutableMessage, returned.ReplyCode, returned.ReplyText, returned.Exchange, returned.RoutingKey)
		default:
			return nil
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var closeErr error
	if p.channel != nil {
		if err := p.channel.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) && closeErr == nil {
			closeErr = err
		}
	}
	if p.connection != nil {
		if err := p.connection.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) && closeErr == nil {
			closeErr = err
		}
	}

	return closeErr
}

var _ outbox.Publisher = (*Publisher)(nil)

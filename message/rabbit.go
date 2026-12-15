package message

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/bytedance/gopkg/util/logger"
	"github.com/rabbitmq/amqp091-go"
)

const (
	defaultPrefetchCount   = 10
	defaultRetryInterval   = 2 * time.Second
	defaultPublishPoolSize = 10
	defaultHandleTimeout   = 30 * time.Second
	publishPoolSizeEnv     = "MESSAGE_PUBLISH_POOL_SIZE"
)

var (
	ErrInvalidConfig     = errors.New("message config is invalid")
	ErrConsumerStarted   = errors.New("message consumer client already started")
	ErrConsumersInited   = errors.New("message consumers already initialized")
	ErrNoConsumer        = errors.New("no consumer registered")
	ErrNilMessage        = errors.New("message is nil")
	ErrNilConsumer       = errors.New("consumer is nil")
	ErrEmptyQueue        = errors.New("queue is empty")
	ErrEmptyRabbitURL    = errors.New("rabbitmq url is empty")
	ErrSenderNotInit     = errors.New("message sender not initialized")
	ErrProducerNotReady  = errors.New("message producer is not ready")
	defaultProducerGroup = newProducerPool()
	defaultSenderMu      sync.RWMutex
	defaultSenderURL     string
	defaultConsumerMu    sync.RWMutex
	defaultConsumers     = make(map[string]Consumer)
	defaultClientMu      sync.Mutex
	defaultClient        *Client
)

// Message 统一消息结构。
type Message struct {
	TraceID     string         `json:"traceId"`
	MessageID   string         `json:"messageId"`
	ContentType string         `json:"contentType"`
	Body        []byte         `json:"body"`
	Headers     map[string]any `json:"headers"`
}

// SendOptions 发送配置。
type SendOptions struct {
	URL         string
	Exchange    string
	RoutingKey  string
	Mandatory   bool
	ContentType string
}

// Consumer 只要实现该接口即可被消费客户端注册。
type Consumer interface {
	Queue() string
	HandleMessage(ctx context.Context, msg *Message) error
}

// BindingConsumer 可选扩展，声明 exchange/routing key 绑定信息。
type BindingConsumer interface {
	Consumer
	Exchange() string
	RoutingKey() string
}

// PermanentError 标记不可重试的错误：报文本身有问题，重投多少次结果都一样。
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }

func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent 将 err 标记为不可重试，消费端收到后直接转入死信队列。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

func isPermanent(err error) bool {
	var target *PermanentError
	return errors.As(err, &target)
}

// RetryPolicy 失败重试的退避阶梯。
// 每次失败按阶梯把消息投递到带 TTL 的重试队列，到期后经死信交换机回到原队列；
// 超过阶梯长度或命中永久错误时进入 <queue>.dlq。
type RetryPolicy struct {
	Backoffs []time.Duration
}

// RetryableConsumer 实现该接口的消费者启用 TTL + DLX 重试。
// 未实现的消费者保持原行为（Nack + requeue）。
type RetryableConsumer interface {
	Consumer
	RetryPolicy() RetryPolicy
}

const (
	retryCountHeader = "x-retry-count"
	dlqSuffix        = ".dlq"
)

// ClientOptions 消费客户端配置。
type ClientOptions struct {
	URL           string
	PrefetchCount int
	RetryInterval time.Duration
	// HandleTimeout 单条消息的处理超时，超时后按失败处理（可重试消费者会进入重试队列）。
	// <= 0 时使用默认值 30s。
	HandleTimeout time.Duration
}

// RegisterConsumer 注册全局消费者，适合在业务包 init() 中调用。
func RegisterConsumer(consumers ...Consumer) error {
	defaultConsumerMu.Lock()
	defer defaultConsumerMu.Unlock()

	for _, consumer := range consumers {
		if consumer == nil {
			return ErrNilConsumer
		}
		queue := consumer.Queue()
		if queue == "" {
			return ErrEmptyQueue
		}
		if _, exists := defaultConsumers[queue]; exists {
			return fmt.Errorf("queue %s already registered", queue)
		}
		defaultConsumers[queue] = consumer
	}
	return nil
}

// MustRegisterConsumer 注册全局消费者，失败时直接终止进程。
func MustRegisterConsumer(consumers ...Consumer) {
	if err := RegisterConsumer(consumers...); err != nil {
		log.Fatal(err)
	}
}

// Send 直接发送消息，不需要显式创建 producer 实例。
func Send(ctx context.Context, opts SendOptions, msg *Message) error {
	if err := validateSendOptions(opts); err != nil {
		return err
	}
	if msg == nil {
		return ErrNilMessage
	}
	if ctx == nil {
		ctx = context.Background()
	}

	producer, err := defaultProducerGroup.Get(opts.URL)
	if err != nil {
		return err
	}
	return producer.Publish(ctx, opts, msg)
}

// InitSender 初始化默认发送器。
func InitSender(url string) error {
	if url == "" {
		return ErrEmptyRabbitURL
	}

	defaultSenderMu.Lock()
	defaultSenderURL = url
	defaultSenderMu.Unlock()
	return nil
}

// SendToQueue 使用初始化后的默认发送器，直接向指定队列发送消息。
// RabbitMQ 下会通过默认 exchange 直接投递到同名队列。
func SendToQueue(ctx context.Context, queue string, msg *Message) error {
	if queue == "" {
		return ErrEmptyQueue
	}

	defaultSenderMu.RLock()
	url := defaultSenderURL
	defaultSenderMu.RUnlock()
	if url == "" {
		return ErrSenderNotInit
	}

	producer, err := defaultProducerGroup.Get(url)
	if err != nil {
		return err
	}
	return producer.SendToQueue(ctx, queue, msg)
}

// CloseSenders 关闭 Send 使用的默认 producer 池。
func CloseSenders() error {
	defaultSenderMu.Lock()
	defaultSenderURL = ""
	defaultSenderMu.Unlock()
	return defaultProducerGroup.Close()
}

// InitConsumers 使用包级注册表初始化并启动消费者。
// 适合“业务包 init() 注册，宿主项目统一启动”的场景。
func InitConsumers(opts ClientOptions) error {
	return StartConsumers(nil, opts)
}

// StartConsumers 使用包级注册表初始化并启动消费者。
// Web/Kitex 项目应传入宿主生命周期 ctx；如果传 nil，则消费者会持续运行直到显式 CloseConsumers。
func StartConsumers(ctx context.Context, opts ClientOptions) error {
	defaultClientMu.Lock()
	if defaultClient != nil {
		defaultClientMu.Unlock()
		return ErrConsumersInited
	}
	defaultClientMu.Unlock()

	client, err := NewClient(opts)
	if err != nil {
		return err
	}

	consumers := snapshotDefaultConsumers()
	if len(consumers) == 0 {
		return ErrNoConsumer
	}
	if err := client.Register(consumers...); err != nil {
		return err
	}
	if err := client.Start(ctx); err != nil {
		return err
	}

	defaultClientMu.Lock()
	defer defaultClientMu.Unlock()
	if defaultClient != nil {
		_ = client.Close()
		return ErrConsumersInited
	}
	defaultClient = client
	return nil
}

// CloseConsumers 关闭包级默认消费者客户端。
func CloseConsumers() error {
	defaultClientMu.Lock()
	client := defaultClient
	defaultClient = nil
	defaultClientMu.Unlock()

	if client == nil {
		return nil
	}
	return client.Close()
}

// Client 是“实现接口即可消费”的客户端。
type Client struct {
	options   ClientOptions
	consumers map[string]Consumer
	mu        sync.Mutex
	started   bool
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewClient 创建消费客户端。
func NewClient(opts ClientOptions) (*Client, error) {
	if err := validateClientOptions(opts); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		options:   normalizeClientOptions(opts),
		consumers: make(map[string]Consumer),
		ctx:       ctx,
		cancel:    cancel,
	}, nil
}

// Register 注册消费者；每个 queue 只能注册一个实现。
func (c *Client) Register(consumers ...Consumer) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.started {
		return ErrConsumerStarted
	}
	for _, consumer := range consumers {
		if consumer == nil {
			return ErrNilConsumer
		}
		queue := consumer.Queue()
		if queue == "" {
			return ErrEmptyQueue
		}
		if _, exists := c.consumers[queue]; exists {
			return fmt.Errorf("queue %s already registered", queue)
		}
		c.consumers[queue] = consumer
	}
	return nil
}

// Start 启动所有已注册的消费者。
func (c *Client) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return nil
	}
	if len(c.consumers) == 0 {
		c.mu.Unlock()
		return ErrNoConsumer
	}

	consumerList := make([]Consumer, 0, len(c.consumers))
	for _, consumer := range c.consumers {
		consumerList = append(consumerList, consumer)
	}
	c.started = true
	c.mu.Unlock()

	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				c.cancel()
			case <-c.ctx.Done():
			}
		}()
	}

	for _, consumer := range consumerList {
		c.wg.Add(1)
		go c.consumeLoop(consumer)
	}
	return nil
}

// Close 停止消费并等待所有后台协程退出。
func (c *Client) Close() error {
	c.cancel()
	c.wg.Wait()
	return nil
}

type producerPool struct {
	mu        sync.Mutex
	producers map[string]*Producer
}

func newProducerPool() *producerPool {
	return &producerPool{producers: make(map[string]*Producer)}
}

func (p *producerPool) Get(url string) (*Producer, error) {
	if url == "" {
		return nil, ErrEmptyRabbitURL
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if producer, ok := p.producers[url]; ok {
		return producer, nil
	}

	producer, err := NewProducer(url)
	if err != nil {
		return nil, err
	}
	p.producers[url] = producer
	return producer, nil
}

func (p *producerPool) Close() error {
	p.mu.Lock()
	producers := make([]*Producer, 0, len(p.producers))
	for _, producer := range p.producers {
		producers = append(producers, producer)
	}
	p.producers = make(map[string]*Producer)
	p.mu.Unlock()

	var closeErr error
	for _, producer := range producers {
		if err := producer.Close(); closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}

// Producer 是可复用的 RabbitMQ 发送端。
// 单连接 + confirm channel 池：channel 独占借还，多个 goroutine 的发送与 confirm
// 等待不再互相串行；连接与池的替换由 mu 保护，发送路径不持锁。
type Producer struct {
	url  string
	size int

	mu          sync.Mutex
	conn        *amqp091.Connection
	notifyClose <-chan *amqp091.Error
	pool        chan *pubChannel

	ctx    context.Context
	cancel context.CancelFunc
}

// pubChannel 独占使用的 confirm channel。
// declared 记录该 channel 已声明过的队列，借出期间不会被并发访问。
type pubChannel struct {
	conn     *amqp091.Connection
	ch       *amqp091.Channel
	confirms <-chan amqp091.Confirmation
	declared map[string]struct{}
}

// NewProducer 创建一个可复用 producer，池大小可由 MESSAGE_PUBLISH_POOL_SIZE 配置。
func NewProducer(url string) (*Producer, error) {
	return NewProducerWithPoolSize(url, publishPoolSizeFromEnv())
}

// NewProducerWithPoolSize 指定 confirm channel 池大小，即最大并行发送数。
func NewProducerWithPoolSize(url string, size int) (*Producer, error) {
	if url == "" {
		return nil, ErrEmptyRabbitURL
	}
	if size <= 0 {
		size = defaultPublishPoolSize
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &Producer{
		url:    url,
		size:   size,
		pool:   make(chan *pubChannel, size),
		ctx:    ctx,
		cancel: cancel,
	}
	if err := p.connect(); err != nil {
		cancel()
		return nil, err
	}
	if err := p.fillPool(); err != nil {
		_ = p.Close()
		return nil, err
	}
	go p.reconnectLoop()
	return p, nil
}

// fillPool 初始化池，保证 acquire 不会因池为空而永久阻塞。
func (p *Producer) fillPool() error {
	conn := p.currentConn()
	if conn == nil {
		return ErrProducerNotReady
	}
	for i := 0; i < p.size; i++ {
		pc, err := p.newChannel(conn)
		if err != nil {
			return err
		}
		p.pool <- pc
	}
	return nil
}

// acquire 借出一个可用 channel；连接已重建或 channel 已关闭时就地替换。
func (p *Producer) acquire(ctx context.Context) (*pubChannel, error) {
	select {
	case <-p.ctx.Done():
		return nil, ErrProducerNotReady
	case <-ctx.Done():
		return nil, ctx.Err()
	case pc := <-p.pool:
		conn := p.currentConn()
		if conn != nil && pc.conn == conn && !pc.ch.IsClosed() {
			return pc, nil
		}
		if conn == nil {
			p.release(pc)
			return nil, ErrProducerNotReady
		}
		_ = pc.ch.Close()
		fresh, err := p.newChannel(conn)
		if err != nil {
			p.release(pc)
			return nil, err
		}
		return fresh, nil
	}
}

func (p *Producer) release(pc *pubChannel) {
	select {
	case p.pool <- pc:
	default:
		_ = pc.ch.Close()
	}
}

func (p *Producer) newChannel(conn *amqp091.Connection) (*pubChannel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, err
	}
	pc := &pubChannel{
		conn:     conn,
		ch:       ch,
		confirms: ch.NotifyPublish(make(chan amqp091.Confirmation, 1)),
		declared: make(map[string]struct{}),
	}
	go func() {
		reason, ok := <-ch.NotifyClose(make(chan *amqp091.Error, 1))
		if ok && reason != nil {
			logger.CtxErrorf(context.Background(), "message producer channel closed: %v", reason)
		}
	}()
	return pc, nil
}

func (p *Producer) currentConn() *amqp091.Connection {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.conn
}

func publishPoolSizeFromEnv() int {
	raw := os.Getenv(publishPoolSizeEnv)
	if raw == "" {
		return defaultPublishPoolSize
	}
	size, err := strconv.Atoi(raw)
	if err != nil || size <= 0 {
		return defaultPublishPoolSize
	}
	return size
}

// Publish 发送消息并等待 broker confirm。
func (p *Producer) Publish(ctx context.Context, opts SendOptions, msg *Message) error {
	if err := validateSendOptions(opts); err != nil {
		return err
	}
	if msg == nil {
		return ErrNilMessage
	}
	if ctx == nil {
		ctx = context.Background()
	}

	return p.publish(ctx, opts.Exchange, opts.RoutingKey, opts.Mandatory, opts.ContentType, "", msg)
}

// SendToQueue 直接向队列发消息。
func (p *Producer) SendToQueue(ctx context.Context, queue string, msg *Message) error {
	if queue == "" {
		return ErrEmptyQueue
	}
	if msg == nil {
		return ErrNilMessage
	}
	if ctx == nil {
		ctx = context.Background()
	}

	return p.publish(ctx, "", queue, false, "", queue, msg)
}

// publish 借用 channel 完成一次带 confirm 的投递。
// declareQueue 非空时按需声明队列，每个 channel 对每个队列只声明一次。
// channel 借出期间独占使用，因此 confirm 不会串到其他消息上。
func (p *Producer) publish(ctx context.Context, exchange, routingKey string, mandatory bool, contentType, declareQueue string, msg *Message) error {
	pc, err := p.acquire(ctx)
	if err != nil {
		return err
	}
	defer p.release(pc)

	if declareQueue != "" {
		if _, ok := pc.declared[declareQueue]; !ok {
			if _, err := pc.ch.QueueDeclare(declareQueue, true, false, false, false, nil); err != nil {
				_ = pc.ch.Close()
				return err
			}
			pc.declared[declareQueue] = struct{}{}
		}
	}

	pub := amqp091.Publishing{
		DeliveryMode: amqp091.Persistent,
		ContentType:  firstNonEmpty(msg.ContentType, contentType, "application/octet-stream"),
		MessageId:    msg.MessageID,
		Body:         msg.Body,
		Headers:      toAMQPHeaders(msg.Headers),
	}
	if msg.TraceID != "" {
		if pub.Headers == nil {
			pub.Headers = amqp091.Table{}
		}
		pub.Headers["trace-id"] = msg.TraceID
	}

	if err := pc.ch.PublishWithContext(ctx, exchange, routingKey, mandatory, false, pub); err != nil {
		_ = pc.ch.Close()
		return err
	}

	select {
	case <-ctx.Done():
		// 放弃等待确认后 channel 上会残留 confirm，关闭它避免下一条消息误读
		_ = pc.ch.Close()
		return ctx.Err()
	case conf, ok := <-pc.confirms:
		if !ok {
			return errors.New("rabbitmq confirm channel closed")
		}
		if !conf.Ack {
			return fmt.Errorf("rabbitmq publish nack deliveryTag=%d", conf.DeliveryTag)
		}
	}
	return nil
}

// Close 关闭 producer。
func (p *Producer) Close() error {
	p.cancel()

	p.mu.Lock()
	conn := p.conn
	p.conn = nil
	p.mu.Unlock()

drain:
	for {
		select {
		case pc := <-p.pool:
			_ = pc.ch.Close()
		default:
			break drain
		}
	}

	if conn != nil {
		_ = conn.Close()
	}
	return nil
}

func (p *Producer) connect() error {
	conn, err := amqp091.Dial(p.url)
	if err != nil {
		return err
	}

	select {
	case <-p.ctx.Done():
		_ = conn.Close()
		return ErrProducerNotReady
	default:
	}

	p.mu.Lock()
	oldConn := p.conn
	p.conn = conn
	p.notifyClose = conn.NotifyClose(make(chan *amqp091.Error, 1))
	p.mu.Unlock()

	if oldConn != nil && !oldConn.IsClosed() {
		_ = oldConn.Close()
	}
	return nil
}

func (p *Producer) reconnectLoop() {
	for {
		notifyClose := p.currentNotifyClose()
		select {
		case <-p.ctx.Done():
			return
		case err, ok := <-notifyClose:
			if !ok || err == nil {
				logger.CtxInfof(context.Background(), "message producer connection closed, reconnecting")
			} else {
				logger.CtxErrorf(context.Background(), "message producer connection closed: %v, reconnecting", err)
			}
		}

		for {
			select {
			case <-p.ctx.Done():
				return
			default:
			}

			if err := p.connect(); err == nil {
				break
			} else {
				logger.CtxErrorf(context.Background(), "message producer reconnect failed: %v", err)
			}

			if !sleepWithContext(p.ctx, defaultRetryInterval) {
				return
			}
		}
	}
}

func (p *Producer) currentNotifyClose() <-chan *amqp091.Error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.notifyClose
}

func (c *Client) consumeLoop(consumer Consumer) {
	defer c.wg.Done()

	queue := consumer.Queue()
	retryInterval := c.options.RetryInterval
	if retryInterval <= 0 {
		retryInterval = defaultRetryInterval
	}

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		conn, err := amqp091.Dial(c.options.URL)
		if err != nil {
			logger.CtxErrorf(context.Background(), "message consumer dial failed queue:[%s] err: %v", queue, err)
			if !sleepWithContext(c.ctx, retryInterval) {
				return
			}
			continue
		}

		ch, err := conn.Channel()
		if err != nil {
			_ = conn.Close()
			logger.CtxErrorf(context.Background(), "message consumer channel failed queue:[%s] err: %v", queue, err)
			if !sleepWithContext(c.ctx, retryInterval) {
				return
			}
			continue
		}

		if err = c.prepareQueue(ch, consumer); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			logger.CtxErrorf(context.Background(), "message consumer prepare failed queue:[%s] err: %v", queue, err)
			if !sleepWithContext(c.ctx, retryInterval) {
				return
			}
			continue
		}

		deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
		if err != nil {
			_ = ch.Close()
			_ = conn.Close()
			logger.CtxErrorf(context.Background(), "message consumer register failed queue:[%s] err: %v", queue, err)
			if !sleepWithContext(c.ctx, retryInterval) {
				return
			}
			continue
		}
		logger.CtxInfof(context.Background(), "message consumer ready queue:[%s]", queue)

	readLoop:
		for {
			select {
			case <-c.ctx.Done():
				break readLoop
			case delivery, ok := <-deliveries:
				if !ok {
					break readLoop
				}
				msg := &Message{
					TraceID:     headerValue(delivery.Headers, "trace-id"),
					MessageID:   delivery.MessageId,
					ContentType: delivery.ContentType,
					Body:        delivery.Body,
					Headers:     fromAMQPHeaders(delivery.Headers),
				}
				logger.CtxInfof(context.Background(), "[%s]-Message received Queue:[%s],MessageID:[%s],Body:[%s]", msg.TraceID, queue, msg.MessageID, string(msg.Body))
				handleCtx, cancelHandle := context.WithTimeout(c.ctx, c.options.HandleTimeout)
				handleErr := consumer.HandleMessage(handleCtx, msg)
				cancelHandle()
				if handleErr != nil {
					if errors.Is(handleErr, context.DeadlineExceeded) {
						logger.CtxErrorf(context.Background(), "[%s]-Message handle timeout Queue:[%s] MessageID:[%s] timeout:[%s]", msg.TraceID, queue, msg.MessageID, c.options.HandleTimeout)
					}
					logger.CtxErrorf(context.Background(), "[%s]-Message handle failed Queue:[%s] MessageID:[%s] err: %v", msg.TraceID, queue, msg.MessageID, handleErr)
					c.handleFailure(delivery, msg, handleErr, consumer)
					continue
				}
				if ackErr := delivery.Ack(false); ackErr != nil {
					logger.CtxErrorf(context.Background(), "[%s]-Message ack failed Queue:[%s] err: %v", msg.TraceID, queue, ackErr)
				}
			}
		}

		_ = ch.Close()
		_ = conn.Close()

		if !sleepWithContext(c.ctx, retryInterval) {
			return
		}
	}
}

// handleFailure 处理消费失败：永久错误直接进死信，暂时性错误按退避阶梯进入 TTL 重试队列，
// 超过阶梯上限后进死信；重投递失败时退回 requeue，避免消息丢失。
func (c *Client) handleFailure(delivery amqp091.Delivery, msg *Message, handleErr error, consumer Consumer) {
	queue := consumer.Queue()
	retryable, ok := consumer.(RetryableConsumer)
	if !ok {
		if nackErr := delivery.Nack(false, true); nackErr != nil {
			logger.CtxErrorf(context.Background(), "[%s]-Message nack failed Queue:[%s] err: %v", msg.TraceID, queue, nackErr)
		}
		return
	}

	attempt := retryAttempt(msg.Headers) + 1
	backoffs := retryable.RetryPolicy().Backoffs
	target := queue + dlqSuffix
	if !isPermanent(handleErr) && attempt <= len(backoffs) {
		target = retryQueueName(queue, backoffs[attempt-1])
	}

	if err := c.republish(c.ctx, target, msg, attempt, handleErr); err != nil {
		logger.CtxErrorf(context.Background(), "[%s]-Message republish failed Queue:[%s] MessageID:[%s] target:[%s] err: %v", msg.TraceID, queue, msg.MessageID, target, err)
		if nackErr := delivery.Nack(false, true); nackErr != nil {
			logger.CtxErrorf(context.Background(), "[%s]-Message nack failed Queue:[%s] err: %v", msg.TraceID, queue, nackErr)
		}
		return
	}

	logger.CtxErrorf(context.Background(), "[%s]-Message moved Queue:[%s] MessageID:[%s] attempt:[%d] target:[%s] err: %v", msg.TraceID, queue, msg.MessageID, attempt, target, handleErr)
	if ackErr := delivery.Ack(false); ackErr != nil {
		logger.CtxErrorf(context.Background(), "[%s]-Message ack failed Queue:[%s] err: %v", msg.TraceID, queue, ackErr)
	}
}

// republish 把消息复制到目标队列（默认交换机直投），并带上重试次数与最后一次失败原因。
func (c *Client) republish(ctx context.Context, queue string, msg *Message, attempt int, cause error) error {
	headers := make(map[string]any, len(msg.Headers)+2)
	maps.Copy(headers, msg.Headers)
	headers[retryCountHeader] = int64(attempt)
	headers["x-last-error"] = truncateText(cause.Error(), 512)

	return Send(ctx, SendOptions{
		URL:        c.options.URL,
		Exchange:   "",
		RoutingKey: queue,
	}, &Message{
		TraceID:     msg.TraceID,
		MessageID:   msg.MessageID,
		ContentType: msg.ContentType,
		Body:        msg.Body,
		Headers:     headers,
	})
}

// declareRetryQueues 声明死信队列与各级 TTL 重试队列。
// 重试队列到期后经默认交换机回到原队列，因此 routing key 显式指定为原队列名。
func declareRetryQueues(ch *amqp091.Channel, queue string, policy RetryPolicy) error {
	if _, err := ch.QueueDeclare(queue+dlqSuffix, true, false, false, false, nil); err != nil {
		return err
	}
	for _, backoff := range policy.Backoffs {
		if backoff <= 0 {
			continue
		}
		args := amqp091.Table{
			"x-message-ttl":             backoff.Milliseconds(),
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": queue,
		}
		if _, err := ch.QueueDeclare(retryQueueName(queue, backoff), true, false, false, false, args); err != nil {
			return err
		}
	}
	return nil
}

func retryQueueName(queue string, backoff time.Duration) string {
	return fmt.Sprintf("%s.retry.%s", queue, backoff)
}

func retryAttempt(headers map[string]any) int {
	if len(headers) == 0 {
		return 0
	}
	switch v := headers[retryCountHeader].(type) {
	case int:
		return v
	case int8:
		return int(v)
	case int16:
		return int(v)
	case int32:
		return int(v)
	case int64:
		return int(v)
	case uint8:
		return int(v)
	case uint16:
		return int(v)
	case uint32:
		return int(v)
	case uint64:
		return int(v)
	case float32:
		return int(v)
	case float64:
		return int(v)
	case string:
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0
		}
		return n
	}
	return 0
}

func truncateText(s string, limit int) string {
	runes := []rune(s)
	if len(runes) <= limit {
		return s
	}
	return string(runes[:limit])
}

func (c *Client) prepareQueue(ch *amqp091.Channel, consumer Consumer) error {
	queue := consumer.Queue()
	if queue == "" {
		return ErrEmptyQueue
	}
	if err := ch.Qos(c.options.PrefetchCount, 0, false); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return err
	}

	if retryable, ok := consumer.(RetryableConsumer); ok {
		if err := declareRetryQueues(ch, queue, retryable.RetryPolicy()); err != nil {
			return err
		}
	}

	binding, ok := consumer.(BindingConsumer)
	if !ok || binding.Exchange() == "" {
		return nil
	}

	return ch.QueueBind(queue, binding.RoutingKey(), binding.Exchange(), false, nil)
}

func validateSendOptions(opts SendOptions) error {
	if opts.URL == "" {
		return fmt.Errorf("%w: url is empty", ErrInvalidConfig)
	}
	return nil
}

func validateClientOptions(opts ClientOptions) error {
	if opts.URL == "" {
		return fmt.Errorf("%w: url is empty", ErrInvalidConfig)
	}
	return nil
}

func normalizeClientOptions(opts ClientOptions) ClientOptions {
	if opts.PrefetchCount <= 0 {
		opts.PrefetchCount = defaultPrefetchCount
	}
	if opts.RetryInterval <= 0 {
		opts.RetryInterval = defaultRetryInterval
	}
	if opts.HandleTimeout <= 0 {
		opts.HandleTimeout = defaultHandleTimeout
	}
	return opts
}

func snapshotDefaultConsumers() []Consumer {
	defaultConsumerMu.RLock()
	defer defaultConsumerMu.RUnlock()

	consumers := make([]Consumer, 0, len(defaultConsumers))
	for _, consumer := range defaultConsumers {
		consumers = append(consumers, consumer)
	}
	return consumers
}

func toAMQPHeaders(headers map[string]any) amqp091.Table {
	if len(headers) == 0 {
		return nil
	}
	table := make(amqp091.Table, len(headers))
	maps.Copy(table, headers)
	return table
}

func fromAMQPHeaders(headers amqp091.Table) map[string]any {
	if len(headers) == 0 {
		return nil
	}
	result := make(map[string]any, len(headers))
	maps.Copy(result, headers)
	return result
}

func headerValue(headers amqp091.Table, key string) string {
	if len(headers) == 0 {
		return ""
	}
	raw, ok := headers[key]
	if !ok {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

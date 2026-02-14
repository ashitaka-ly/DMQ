package pubsub

import "sync"

type Broker struct {
	mu     sync.RWMutex
	topics map[string]map[chan string]struct{}
}

func New() *Broker {
	return &Broker{topics: make(map[string]map[chan string]struct{})}
}

func (b *Broker) Subscribe(topic string) chan string {
	ch := make(chan string, 16)
	b.mu.Lock()
	defer b.mu.Unlock()
	subs, ok := b.topics[topic]
	if !ok {
		subs = make(map[chan string]struct{})
		b.topics[topic] = subs
	}
	subs[ch] = struct{}{}
	return ch
}

func (b *Broker) Unsubscribe(topic string, ch chan string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	subs, ok := b.topics[topic]
	if !ok {
		return
	}
	delete(subs, ch)
	close(ch)
	if len(subs) == 0 {
		delete(b.topics, topic)
	}
}

func (b *Broker) Publish(topic, msg string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	subs, ok := b.topics[topic]
	if !ok {
		return
	}
	for ch := range subs {
		select {
		case ch <- msg:
		default:
		}
	}
}

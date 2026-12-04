package main

import (
	"errors"
	"strings"
	"sync"
	"treenity/protocol"
)

type Topic struct {
	mu       sync.RWMutex
	name     string
	storage  []Message
	filter   PrefixFilter
	messages chan protocol.ProduceReq
	requests chan protocol.Request
	server   *Server
}

func (t *Topic) run(s *Server) {
	for {
		req := <-t.requests
		switch r := req.(type) {
		case protocol.ProduceReq:
			t.mu.Lock()
			t.storage = append(t.storage,
				Message{key: r.Key, value: r.Value})
			t.mu.Unlock()
			consumers := t.filter.Match(r.Key)
			for _, c := range consumers {
				select {
				case c.notify <- struct{}{}:
				default:
				}
			}
		case protocol.SubscribeReq:
			consumer := &Consumer{
				name:   r.Name,
				prefix: r.Prefix,
				fifo:   strings.Join([]string{s.IPC, string(r.PID)}, ".")}
			t.filter.Insert(r.Prefix, consumer)
			// go deliver(consumer, s)
		case protocol.DisconnectReq:
		}
	}
}

// func sendMessage(key string, value string, f *os.File) {
// 	message := [][]byte{
// 		[]byte(key),
// 		[]byte(value)}
// 	f.Write(bytes.Join(message, []byte("")))
// }

// func deliver(c *Consumer, s *Server) error {
// 	f, err := os.OpenFile(c.fifo, os.O_RDWR, 0666)
// 	if err != nil {
// 		return err
// 	}
// 	defer f.Close()
// 	client := s.clients.Get(c.name)
// 	sigCh := make(chan os.Signal, 1)
// 	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
// loop:
// 	for {
// 		select {
// 		case <-c.notify:
// 			messages := s.topics[client.Topic].storage
// 			for _, m := range messages {
// 				sendMessage(m.key, m.value, f)
// 			}
// 		case <-sigCh:
// 			break loop
// 		}
// 	}
// 	return errors.New("client disconnected")
// }

func CreateTopic(request protocol.CreateReq, s *Server) error {
	t := &Topic{
		name:     request.Topic,
		filter:   PrefixFilter{root: newNode()},
		messages: make(chan protocol.ProduceReq, 16),
		requests: make(chan protocol.Request, 1),
		server:   s}
	s.mu.Lock()
	_, exists := s.topics[request.Topic]
	if !exists {
		s.topics[request.Topic] = t
		s.t_list = append(s.t_list, t.name)
	}
	s.mu.Unlock()
	if exists {
		Reply(request.PID, int(protocol.StatusOK),
			"error: topic already exists")
		return errors.New("error: topic already exists")
	}
	go t.run(s)
	if err := Reply(request.PID, 0, "topic created"); err != nil {
		return err
	}
	return nil
}

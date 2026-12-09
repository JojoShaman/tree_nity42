package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"treenity/protocol"
)

type Topic struct {
	mu       sync.RWMutex
	name     string
	storage  []Message
	filter   PrefixFilter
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
				c.notify <- struct{}{}
			}
		case protocol.SubscribeReq:
			c := s.clients.Get(r.Name)
			t.filter.Insert(r.Prefix, c.Consumer)
			go func() {
				if err := deliver(c.Consumer, s); err != nil {
					fmt.Fprintln(os.Stderr, err.Error())
				}
			}()
		case protocol.DisconnectReq:
			c := s.clients.Get(r.Client)
			t.filter.Remove(c.Prefix, c.Consumer)
			c.Consumer.done <- struct{}{}
		}
	}
}

func sendMessage(key string, value string, f *os.File, offset uint32) {
	keyLen := len(key)
	valLen := len(value)
	p_len := keyLen + valLen + 4*3
	buff := make([]byte, 5+p_len)
	pos := 0
	buff[pos] = protocol.StatusOK
	pos += 1
	binary.LittleEndian.PutUint32(buff[pos:], uint32(p_len))
	pos += 4
	binary.LittleEndian.PutUint32(buff[pos:], offset)
	pos += 4
	binary.LittleEndian.PutUint32(buff[pos:], uint32(keyLen))
	pos += 4
	copy(buff[pos:], key)
	pos += keyLen
	binary.LittleEndian.PutUint32(buff[pos:], uint32(valLen))
	pos += 4
	copy(buff[pos:], []byte(value))
	if _, err := f.Write(buff); err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
	}
}

func deliver(c *Consumer, s *Server) error {
	f, err := os.OpenFile(c.fifo, os.O_RDWR, 0666)
	if err != nil {
		return err
	}
	defer f.Close()
	client := s.clients.Get(c.name)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
loop:
	for {
		select {
		case <-c.notify:
			s.mu.Lock()
			s.topics[client.Topic].mu.Lock()
			m := s.topics[client.Topic].storage[client.Offset]
			for {
				fmt.Println(client.Prefix)
				if client.Prefix == "" || m.key == client.Prefix {
					s.topics[client.Topic].mu.Unlock()
					s.mu.Unlock()
					sendMessage(m.key, m.value, f, client.Offset)
					break
				}
				m = s.topics[client.Topic].storage[client.Offset]
				if client.Offset >= uint32(len(s.topics[client.Topic].storage)) {
					s.topics[client.Topic].mu.Unlock()
					s.mu.Unlock()
					break
				}
			}
		case <-c.done:
			return nil
		case <-sigCh:
			break loop
		}
	}
	return errors.New("client disconnected")
}

func CreateTopic(request protocol.CreateReq, s *Server) error {
	t := &Topic{
		name:     request.Topic,
		filter:   PrefixFilter{root: newNode()},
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

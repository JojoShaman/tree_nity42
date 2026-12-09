package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"treenity/protocol"
)

func HandleRequest(
	req protocol.Request, s *Server) {
	switch r := req.(type) {
	case protocol.CreateReq:
		handleCreate(r, s)
	case protocol.ProduceReq:
		handleProduce(r, s)
	case protocol.SubscribeReq:
		handleSubscribe(r, s)
	case protocol.CommitReq:
		handleCommit(r, s)
	case protocol.ListReq:
		handleList(r, s)
	case protocol.InfoReq:
		handleInfo(r, s)
	case protocol.DisconnectReq:
		handleDisconnect(r, s)
	default:
	}
}

func handleDisconnect(
	r protocol.DisconnectReq, s *Server) {
	client := s.clients.Get(r.Client)
	client.Connected = false
	s.topics[client.Topic].requests <- r
	fmt.Fprintf(os.Stderr,
		"%s disconnected\n", r.Client)
}

func handleCreate(
	r protocol.CreateReq, s *Server) {
	if err := CreateTopic(r, s); err != nil {
		fmt.Fprintf(os.Stderr,
			"create:%s\n", err)
	}
}

func handleProduce(
	r protocol.ProduceReq, s *Server) {
	s.mu.Lock()
	t, exists := s.topics[r.Topic]
	if !exists {
		fmt.Fprintln(os.Stderr,
			"produce: topic not found")
		return
	}
	t.mu.Lock()
	t.requests <- r
	t.mu.Unlock()
	s.mu.Unlock()

}

func handleSubscribe(
	r protocol.SubscribeReq, s *Server) {
	if _, exists := s.topics[r.Topic]; !exists {
		Reply(r.PID,
			int(protocol.StatusClient),
			"topic: not found")
		return
	}
	clientIPC := fmt.Sprintf("%s.%s", s.IPC, r.Name)
	client := s.clients.Get(r.Name)
	if client == nil {
		client = &ClientMeta{
			Name:      r.Name,
			Topic:     r.Topic,
			Prefix:    r.Prefix,
			IPC:       clientIPC,
			Connected: true,
			LastSeen:  time.Now(),
			Consumer: &Consumer{
				name:   r.Name,
				prefix: r.Prefix,
				fifo:   clientIPC,
				notify: make(chan struct{}, 1),
				done:   make(chan struct{}, 1)}}

		if r.HassOffset {
			client.Offset = r.Offset
		}
		s.clients.Insert(client)
	} else {
		if client.Connected {
			Reply(r.PID,
				int(protocol.StatusClient),
				"client already connected")
			return
		} else {
			offset := client.Offset
			if r.HassOffset {
				offset = r.Offset
			} else {
				if r.Topic != client.Topic {
					offset = 0
				}
			}
			client.Prefix = r.Prefix
			client.Topic = r.Topic
			client.Offset = offset
			client.Connected = true
			client.LastSeen = time.Now()
		}
	}
	s.topics[client.Topic].requests <- r
	Reply(r.PID,
		int(protocol.StatusOK),
		fmt.Sprintf("subscribed to %s", client.Topic))
}

func handleCommit(r protocol.CommitReq, s *Server) {
	s.mu.Lock()
	client := s.clients.Get(r.Client)
	s.topics[client.Topic].mu.Lock()
	storageLength := uint32(
		len(s.topics[client.Topic].storage))
	if client.Offset < storageLength {
		client.Offset = r.Offset
		if storageLength-client.Offset > 0 {
			client.Consumer.notify <- struct{}{}
		}
	}
	s.topics[client.Topic].mu.Unlock()
	s.mu.Unlock()
}

func handleList(r protocol.ListReq, s *Server) {
	if None := len(s.t_list); None == 0 {
		Reply(r.PID,
			int(protocol.StatusClient),
			"no topics yet")
		return
	}
	Reply(r.PID, int(protocol.StatusOK),
		fmt.Sprint(strings.Join(s.t_list, ",")))
}

func BuildInfoJSON(info ClientInfo) (string, error) {
	msg, err := json.Marshal(info)
	if err != nil {
		return "", err
	}
	return string(msg), nil
}

func handleInfo(r protocol.InfoReq, s *Server) {
	client := s.clients.Get(r.Client)
	if client == nil {
		Reply(r.PID,
			int(protocol.StatusClient),
			"client not found")
		return
	}
	info := ClientInfo{
		Client: client.Name,
		Topic:  client.Topic,
		Offset: client.Offset,
		Prefix: client.Prefix,
		IPC:    client.IPC,
	}
	msg, err := BuildInfoJSON(info)
	if err != nil {
		fmt.Fprintf(os.Stderr, "json.Marshal failed\n")
		Reply(r.PID,
			int(protocol.StatusGeneral),
			"json.Marshal failed")
		return
	}
	Reply(r.PID, int(protocol.StatusOK), string(msg))
}

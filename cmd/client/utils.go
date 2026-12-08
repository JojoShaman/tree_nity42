package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"treenity/protocol"
)

type Msg struct {
	Key   string
	Value string
	Error error
}

// type MsgRaw struct {
// 	KeySize   int32
// 	Key       []byte
// 	ValueSize int32
// 	Value     string
// 	Error     error
// }

func processInput(text string) Msg {
	before, after, sep := strings.Cut(text, ":")
	if _, _, sep2 := strings.Cut(after, ":"); sep2 || !sep {
		return Msg{Key: "", Value: "", Error: &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  "\nwrong input format, exptected: key:value"}}
	}
	return Msg{Key: before, Value: after, Error: nil}
}

func scanner(ch chan Msg) {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		if m := processInput(scanner.Text()); m.Error != nil {
			fmt.Fprintln(os.Stderr, "error reading input:", m.Error)
		} else {
			ch <- m
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "error reading input:", err)
	}
	close(ch)
}

func Produce(fifo string, pid uint32, topic string) error {
	produceCh := make(chan Msg, 1)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go scanner(produceCh)
	for {
		select {
		case publish, ok := <-produceCh:
			if !ok {
				return nil
			}
			if message, err := protocol.ProduceEncode(
				protocol.TypeProduce,
				pid, topic,
				publish.Key,
				publish.Value); err != nil {
				return &protocol.ExitError{
					Code: int(protocol.StatusGeneral),
					Msg:  err.Error()}
			} else {
				if err := SendRequest(fifo, message); err != nil {
					return err
				}
			}

		case <-sigCh:
			return &protocol.ExitError{
				Code: int(protocol.StatusOK),
				Msg:  "\ninterrupted"}
		}
	}
}

func Consume(r io.Reader, fifo string, pid uint32, client string) error {
	msgCh := make(chan protocol.Response, 16)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, msgCh)
	for {
		select {
		case msg, ok := <-msgCh:
			if !ok {
				return &protocol.ExitError{
					Code: int(protocol.StatusIPC),
					Msg:  "\nserver not responding"}
			}
			fmt.Println(string(msg.Payload))
			if commit, err := protocol.CommitEncode(
				protocol.TypeCommit, pid, client); err != nil {
				return &protocol.ExitError{
					Code: int(protocol.StatusGeneral),
					Msg:  err.Error()}
			} else {
				SendRequest(fifo, commit)
			}
		case <-sigCh:
			return disconnect(fifo, pid, client)
		}
	}
}

func WaitReply(r io.Reader) error {
	repCh := make(chan protocol.Response, 1)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, repCh)

	select {
	case <-time.After(3 * time.Second):
		return &protocol.ExitError{
			Code: int(protocol.StatusIPC),
			Msg:  "\nserver not responding"}
	case rep, ok := <-repCh:
		if !ok {
			return &protocol.ExitError{
				Code: int(protocol.StatusIPC),
				Msg:  "\nserver not responding"}
		}
		if rep.Status != protocol.StatusOK {
			return &protocol.ExitError{
				Code: int(rep.Status),
				Msg:  string(rep.Payload)}
		}
		fmt.Print(string(rep.Payload))
		return nil
	case <-sigCh:
		return &protocol.ExitError{
			Code: int(protocol.StatusOK),
			Msg:  "\ninterrupted"}
	}
}

func disconnect(fifo string, pid uint32, client string) error {
	sentinel, err := protocol.DisconnectEncode(
		protocol.TypeDisconnect, pid, client)
	if err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	if err := SendRequest(fifo, sentinel); err != nil {
		return err
	}
	return &protocol.ExitError{
		Code: int(protocol.StatusOK),
		Msg:  "\ninterrupted"}
}

func MakeFifo(path string) (func(), error) {
	os.Remove(path)
	if err := syscall.Mkfifo(path, 0666); err != nil {
		return nil, &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	return func() { os.Remove(path) }, nil
}

func OpenReplyFifo(path string, flag int) (*os.File, func(), error) {
	f, err := os.OpenFile(path, flag, 0)
	if err != nil {
		os.Remove(path)
		return nil, nil, &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  err.Error()}
	}
	return f, func() { f.Close() }, nil
}

func SendRequest(ipc string, req []byte) error {
	f, err := os.OpenFile(ipc, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		code := protocol.StatusGeneral
		if errors.Is(err, syscall.ENXIO) {
			code = protocol.StatusIPC
		}
		return &protocol.ExitError{
			Code: int(code),
			Msg:  err.Error()}
	}
	defer f.Close()
	_, err = f.Write(req)
	if err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusIPC),
			Msg:  err.Error()}
	}
	return err
}

func waitResponse(r io.Reader, ch chan protocol.Response) {
	defer close(ch)
	for {
		rep, err := protocol.ReadResponse(r)
		if err != nil {
			return
		}
		ch <- rep
	}
}

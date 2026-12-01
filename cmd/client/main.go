package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"treenity/protocol"
)

func main() {
	err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

type response struct {
	status  byte
	payload []byte
}

func ReadResponse(r io.Reader) (response, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return response{}, err
	}
	msg_len := binary.LittleEndian.Uint32(header[1:5])
	message := make([]byte, msg_len)
	if _, err := io.ReadFull(r, message); err != nil {
		return response{}, err
	}
	return response{status: header[0], payload: message}, nil

}

func waitResponse(r io.Reader, ch chan response) {
	for {
		rep, err := ReadResponse(r)
		if err != nil {
			continue
		}
		ch <- rep
	}
}

func run() error {
	args := os.Args
	if len(args) <= 2 {
		return errors.New(protocol.Usage)
	}
	pid := uint32(os.Getpid())
	req, err := protocol.Encode(args, pid)
	if err != nil {
		return err
	}

	reply, cleanReply, err := openReplyFifo(
		fmt.Sprintf("/tmp/treenity.reply.%d", pid))
	if err != nil {
		return err
	}
	defer cleanReply()

	var sub *os.File
	if args[2] == "subscribe" {
		var cleanSub func()
		sub, cleanSub, err = openReplyFifo(
			fmt.Sprintf("%s.%s", args[1], args[4]))
		if err != nil {
			return err
		}
		defer cleanSub()
	}

	if err := sendRequest(args[1], req); err != nil {
		return err
	}
	if err := waitReply(reply); err != nil {
		return err
	}
	if sub == nil {
		return nil
	}
	return consume(sub, args[1], pid, args[4])
}

func consume(r io.Reader, fifo string, pid uint32, client string) error {
	msgCh := make(chan response, 16)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, msgCh)

	for {
		select {
		case msg := <-msgCh:
			fmt.Print(string(msg.payload))
		case <-sigCh:
			sentinel, err := protocol.DisconnectEncode(
				protocol.TypeDisconnect, pid, client)
			if err != nil {
				return err
			}
			if err := sendRequest(fifo, sentinel); err != nil {
				return err
			}
			return errors.New("\ninterrupted")
		}
	}
}

func openReplyFifo(path string) (*os.File, func(), error) {
	os.Remove(path)
	if err := syscall.Mkfifo(path, 0666); err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		os.Remove(path)
		return nil, nil, err
	}
	return f, func() { f.Close(); os.Remove(path) }, nil
}

func sendRequest(ipc string, req []byte) error {
	f, err := os.OpenFile(ipc, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(req)
	return err
}

func waitReply(r io.Reader) error {
	repCh := make(chan response, 1)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go waitResponse(r, repCh)

	select {
	case rep := <-repCh:
		if rep.status != protocol.StatusOK {
			return errors.New(string(rep.payload))
		}
		fmt.Print(string(rep.payload))
		return nil
	case <-sigCh:
		return errors.New("\ninterrupted")
	}
}

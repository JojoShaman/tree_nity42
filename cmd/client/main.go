package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"treenity/protocol"
)

func createRequest(rType byte, pid uint32, body string) []byte {
	buff := make([]byte, 9+len(body))
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(len(body)))
	copy(buff[9:], []byte(body))
	return buff
}

func listRequest(rType byte, pid uint32) []byte {
	buff := make([]byte, 9)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(0))
	return buff
}

func request(args []string, pid uint32) ([]byte, error) {
	if args[2] == "create" {
		return createRequest(protocol.TypeCreate, pid, args[3]), nil
	}
	if args[2] == "list" {
		return listRequest(protocol.TypeList, pid), nil
	}
	return []byte{}, fmt.Errorf("invalid request")
}

func ReadResponse(r io.Reader) ([]byte, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	msg_len := binary.LittleEndian.Uint32(header[1:5])
	message := make([]byte, msg_len)
	if _, err := io.ReadFull(r, message); err != nil {
		return nil, err
	}
	return message, nil

}

func waitResponse(r io.Reader, ch chan []byte) {
	for {
		rep, err := ReadResponse(r)
		if err != nil {
			continue
		}
		ch <- rep
	}
}

func main() {
	err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func run() error {
	args := os.Args
	f, err := os.OpenFile(args[1], os.O_WRONLY, 0)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	pid := uint32(os.Getpid())
	reply_ipc := fmt.Sprintf("/tmp/treenity.reply.%d", pid)
	os.Remove(reply_ipc)
	defer os.Remove(reply_ipc)
	syscall.Mkfifo(reply_ipc, 0666)
	req, err := request(args, pid)
	if err != nil {
		return err
	}
	repCh := make(chan []byte, 1)
	sigCh := make(chan os.Signal, 1)
	if rep, err := os.OpenFile(reply_ipc, os.O_RDWR, 0); err != nil {
		return err
	} else {
		defer rep.Close()
		go waitResponse(rep, repCh)
	}
	f.Write(req)
	f.Close()
loop:
	for {
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		select {
		case rep := <-repCh:
			fmt.Println(string(rep))
			break loop
		case <-sigCh:
			fmt.Printf("\na problem occured on client side\n")
			break loop
		}
	}
	return nil
}

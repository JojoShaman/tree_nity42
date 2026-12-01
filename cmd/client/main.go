package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"treenity/protocol"
)

const Usage = `Usage:
  ./client <ipc_identifier> <command> [arguments]

Commands:
  create <topic_name>                 create a new topic
  list                                list all topics
  produce <topic_name> [--raw]        send messages read from stdin
  subscribe <topic_name> <name>       receive messages from a topic
      [--prefix <prefix>]               only keys starting with <prefix>
      [--offset <offset>]               start at a given offset
      [--raw]                           binary output
  info <subscriber_name>              show a subscriber's metadata

Example:
  ./client /tmp/treenity.server.1234 create user_events`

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

func infoRequest(rType byte, pid uint32, args []string) ([]byte, error) {
	if len(args) < 4 {
		return nil, fmt.Errorf(
			"missing arguments for info;\n%s", Usage)
	}
	subName := args[3]
	buff := make([]byte, 9+len(subName))
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(len(subName)))
	copy(buff[9:], []byte(subName))
	return buff, nil
}

func subscribeRequest(
	rType byte, pid uint32, args []string) ([]byte, bool, error) {
	if len(args) < 5 {
		return nil, false, fmt.Errorf(
			"missing arguments for subscribe;\n%s", Usage)
	}
	topic, name := args[3], args[4]
	var prefix string
	var offset uint32
	var hasOffset, raw bool

	for i := 5; i < len(args); i++ {
		switch args[i] {
		case "--raw":
			raw = true
		case "--prefix":
			i++
			if i >= len(args) {
				return nil, false, fmt.Errorf(
					"--prefix needs a value;\n%s", Usage)
			}
			prefix = args[i]
		case "--offset":
			i++
			if i >= len(args) {
				return nil, false, fmt.Errorf(
					"--offset needs a value;\n%s", Usage)
			}
			n, err := strconv.ParseUint(args[i], 10, 32)
			if err != nil {
				return nil, false, fmt.Errorf(
					"invalid offset: %s", args[i])
			}
			offset = uint32(n)
			hasOffset = true
		default:
			return nil, false, fmt.Errorf(
				"unknown option %s;\n%s", args[i], Usage)
		}
	}

	bodyLen := 1 + 4 + 3*4 + len(topic) + len(name) + len(prefix)
	buff := make([]byte, 9+bodyLen)
	buff[0] = rType
	binary.LittleEndian.PutUint32(buff[1:5], pid)
	binary.LittleEndian.PutUint32(buff[5:9], uint32(bodyLen))

	pos := 9
	if hasOffset {
		buff[pos] = 1
	}
	pos++
	binary.LittleEndian.PutUint32(buff[pos:], offset)
	pos += 4
	for _, s := range []string{topic, name, prefix} {
		binary.LittleEndian.PutUint32(buff[pos:], uint32(len(s)))
		pos += 4
		pos += copy(buff[pos:], s)
	}
	return buff, raw, nil
}

func request(args []string, pid uint32) ([]byte, error) {
	req := args[2]
	switch req {
	case "create":
		if len(args) != 4 {
			return nil, fmt.Errorf(
				"missing arguments for create;\n%s", Usage)
		}
		return createRequest(protocol.TypeCreate, pid, args[3]), nil
	case "list":
		return listRequest(protocol.TypeList, pid), nil
	case "info":
		return infoRequest(protocol.TypeInfo, pid, args)
	case "subscribe":
		r, _, err := subscribeRequest(protocol.TypeSubscribe, pid, args)
		return r, err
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
	if len(args) <= 2 {
		return fmt.Errorf(Usage)
	}
	f, err := os.OpenFile(args[1], os.O_WRONLY, 0)
	if err != nil {
		return err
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

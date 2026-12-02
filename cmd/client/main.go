package main

import (
	"errors"
	"fmt"
	"os"
	"treenity/protocol"
)

type subOpen struct {
	file *os.File
	err  error
}

var ee *protocol.ExitError

func main() {
	err := run()
	if err != nil {
		if errors.As(err, &ee) {
			fmt.Fprintln(os.Stderr, ee.Msg)
			os.Exit(ee.Code)
		} else {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(0)
}

func run() error {
	args := os.Args
	if len(args) <= 2 {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  protocol.Usage}
	}
	pid := uint32(os.Getpid())
	req, err := protocol.Encode(args, pid)
	if err != nil {
		return err
	}

	replyPath := fmt.Sprintf("/tmp/treenity.reply.%d", pid)
	rmReply, err := MakeFifo(replyPath)
	if err != nil {
		return err
	}
	defer rmReply()
	reply, closeReply, err := OpenReplyFifo(replyPath, os.O_RDWR)
	if err != nil {
		return err
	}
	defer closeReply()

	var subCh chan subOpen
	if args[2] == "subscribe" {
		subPath := fmt.Sprintf("%s.%s", args[1], args[4])
		rmSub, err := MakeFifo(subPath)
		if err != nil {
			return err
		}
		defer rmSub()
		subCh = make(chan subOpen, 1)
		go func() {
			f, _, err := OpenReplyFifo(subPath, os.O_RDONLY)
			subCh <- subOpen{f, err}
		}()
	}

	if err := SendRequest(args[1], req); err != nil {
		return err
	}
	if err := WaitReply(reply); err != nil {
		return err
	}
	if subCh == nil {
		return nil
	}

	res := <-subCh
	if res.err != nil {
		return &protocol.ExitError{
			Code: int(protocol.StatusGeneral),
			Msg:  res.err.Error()}
	}
	defer res.file.Close()
	return Consume(res.file, args[1], pid, args[4])
}

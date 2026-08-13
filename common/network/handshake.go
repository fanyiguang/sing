package network

import (
	"io"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
)

type HandshakeFailure interface {
	HandshakeFailure(err error) error
}

type HandshakeSuccess interface {
	HandshakeSuccess() error
}

func ReportHandshakeFailure(conn any, err error) error {
	if handshakeConn, isHandshakeConn := common.Cast[HandshakeFailure](conn); isHandshakeConn {
		return E.Append(err, handshakeConn.HandshakeFailure(err), func(err error) error {
			return E.Cause(err, "write handshake failure")
		})
	}
	return err
}

func ReportHandshakeSuccess(conn any) error {
	if handshakeConn, isHandshakeConn := common.Cast[HandshakeSuccess](conn); isHandshakeConn {
		return handshakeConn.HandshakeSuccess()
	}
	return nil
}

func CloseOnHandshakeFailure(reporter io.Closer, onClose CloseHandlerFunc, err error) error {
	if err != nil {
		if handshakeConn, isHandshakeConn := common.Cast[HandshakeFailure](reporter); isHandshakeConn {
			hErr := handshakeConn.HandshakeFailure(err)
			err = E.Append(err, hErr, func(err error) error {
				if closer, isCloser := reporter.(io.Closer); isCloser {
					err = E.Append(err, closer.Close(), func(err error) error {
						return E.Cause(err, "close")
					})
				}
				return E.Cause(err, "write handshake failure")
			})
		} else {
			if tcpConn, isTCPConn := common.Cast[interface {
				SetLinger(sec int) error
			}](reporter); isTCPConn {
				tcpConn.SetLinger(0)
			}
		}
		err = E.Append(err, reporter.Close(), func(err error) error {
			return E.Cause(err, "close")
		})
	}
	if onClose != nil {
		onClose(err)
	}
	return err
}

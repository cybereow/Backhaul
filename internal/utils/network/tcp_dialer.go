package network

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"time"
)

func TcpDialer(ctx context.Context, remoteAddress string, localSrc string, timeout time.Duration, keepAlive time.Duration, nodelay bool, retry int, SO_RCVBUF int, SO_SNDBUF, mss int) (*net.TCPConn, error) {
	var tcpConn *net.TCPConn
	var err error

	retries := retry           // Number of retries
	backoff := 1 * time.Second // Initial backoff duration

	for i := 0; i < retries; i++ {
		// Attempt to establish a TCP connection
		tcpConn, err = attemptTcpDialer(ctx, remoteAddress, localSrc, timeout, keepAlive, nodelay, SO_RCVBUF, SO_SNDBUF, mss)
		if err == nil {
			// Connection successful
			return tcpConn, nil
		}

		// If this is the last retry, return the error
		if i == retries-1 {
			break
		}

		// Log retry attempt and wait before retrying
		time.Sleep(backoff)
		backoff *= 2 // Exponential backoff (double the wait time after each failure)
	}

	return nil, err
}

// func attemptTcpDialer(ctx context.Context, address string, timeout time.Duration, keepAlive time.Duration, nodelay bool, SO_RCVBUF int, SO_SNDBUF int) (*net.TCPConn, error) {
func attemptTcpDialer(
	ctx context.Context,
	remoteAddress string,
	localSrc string,
	timeout time.Duration,
	keepAlive time.Duration,
	nodelay bool,
	SO_RCVBUF int,
	SO_SNDBUF int,
	mss int,
) (*net.TCPConn, error) {

	host, port, dialer, candidates, err := prepareDialCandidates(ctx, remoteAddress, localSrc, timeout, keepAlive, SO_RCVBUF, SO_SNDBUF, mss)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 1 {
		conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(candidates[0].String(), port))
		if err != nil {
			if ip := net.ParseIP(host); ip == nil && ctx.Err() == nil {
				defaultIPHealth.recordFailure(candidates[0].String(), max(timeout*4, 60*time.Second), time.Now())
			}
			return nil, err
		}
		if ip := net.ParseIP(host); ip == nil {
			defaultIPHealth.recordSuccess(candidates[0].String())
		}
		return finishTCPConn(conn, nodelay)
	}

	var overallDeadline time.Time
	if timeout > 0 {
		overallDeadline = time.Now().Add(timeout)
	}
	if d, ok := ctx.Deadline(); ok && (overallDeadline.IsZero() || d.Before(overallDeadline)) {
		overallDeadline = d
	}

	var lastErr error
	for i, cand := range candidates {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		dialCtx := ctx
		var cancel context.CancelFunc
		if !overallDeadline.IsZero() {
			rem := time.Until(overallDeadline)
			if rem <= 0 {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, context.DeadlineExceeded
			}
			left := len(candidates) - i
			perTry := rem / time.Duration(left)
			if left > 1 && perTry > 2*time.Second {
				perTry = 2 * time.Second
			}
			if perTry <= 0 {
				perTry = rem
			}
			dialCtx, cancel = context.WithTimeout(ctx, perTry)
		}
		conn, err := dialer.DialContext(dialCtx, "tcp", net.JoinHostPort(cand.String(), port))
		if cancel != nil {
			cancel()
		}
		if err == nil {
			defaultIPHealth.recordSuccess(cand.String())
			return finishTCPConn(conn, nodelay)
		}
		if ctx.Err() == nil {
			cooldownBase := max(timeout*4, 60*time.Second)
			defaultIPHealth.recordFailure(cand.String(), cooldownBase, time.Now())
		}
		lastErr = err
	}
	return nil, lastErr
}

func prepareDialCandidates(
	ctx context.Context,
	remoteAddress string,
	localSrc string,
	timeout time.Duration,
	keepAlive time.Duration,
	SO_RCVBUF int,
	SO_SNDBUF int,
	mss int,
) (host, port string, dialer *net.Dialer, candidates []net.IPAddr, err error) {
	host, port, err = net.SplitHostPort(remoteAddress)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("DNS resolution: %v", err)
	}

	var localTCPAddr *net.TCPAddr
	if localSrc != "" {
		localTCPAddr, err = net.ResolveTCPAddr("tcp", localSrc)
		if err != nil {
			return "", "", nil, nil, fmt.Errorf("failed to resolve local address: %v", err)
		}
	}

	// Options
	dialer = &net.Dialer{
		Control: func(network, address string, s syscall.RawConn) error {
			err := ReusePortControl(network, address, s)
			if err != nil {
				return err
			}

			// SO_RCVBUF / SO_SNDBUF via the FORCE variants when privileged, so the
			// configured buffer isn't silently clamped to net.core.rmem_max /
			// wmem_max on the client's dialed legs (see setRecvBuf / setSendBuf).
			var sockErr error
			if SO_RCVBUF > 0 {
				if err := s.Control(func(fd uintptr) {
					if e := setRecvBuf(int(fd), SO_RCVBUF); e != nil {
						sockErr = fmt.Errorf("failed to set SO_RCVBUF: %v", e)
					}
				}); err != nil {
					return err
				}
				if sockErr != nil {
					return sockErr
				}
			}

			if SO_SNDBUF > 0 {
				if err := s.Control(func(fd uintptr) {
					if e := setSendBuf(int(fd), SO_SNDBUF); e != nil {
						sockErr = fmt.Errorf("failed to set SO_SNDBUF: %v", e)
					}
				}); err != nil {
					return err
				}
				if sockErr != nil {
					return sockErr
				}
			}

			// Set MSS (Maximum Segment Size)
			if mss > 0 {
				if err := s.Control(func(fd uintptr) {
					if e := syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, mss); e != nil {
						sockErr = fmt.Errorf("failed to set MSS: %v", e)
					}
				}); err != nil {
					return err
				}
				if sockErr != nil {
					return sockErr
				}
			}

			return nil

		},
		Timeout:         timeout, // Set the connection timeout
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Interval: keepAlive, Count: 9, Idle: 0},
		LocalAddr:       localTCPAddr,
	}

	if host == "" {
		// Preserve net.ResolveTCPAddr semantics for empty-host destinations
		// such as ":8080" (local loopback on that port).
		addr, rerr := net.ResolveTCPAddr("tcp", remoteAddress)
		if rerr != nil {
			return "", "", nil, nil, fmt.Errorf("DNS resolution: %v", rerr)
		}
		ip := addr.IP
		if ip == nil {
			ip = net.IPv4(127, 0, 0, 1)
		}
		return host, port, dialer, []net.IPAddr{{IP: ip, Zone: addr.Zone}}, nil
	}

	if ip := net.ParseIP(host); ip != nil {
		return host, port, dialer, []net.IPAddr{{IP: ip}}, nil
	}

	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil || len(ips) == 0 {
		return "", "", nil, nil, fmt.Errorf("DNS resolution: %v", err)
	}
	if len(ips) == 1 {
		return host, port, dialer, ips, nil
	}
	return host, port, dialer, defaultIPHealth.orderIPsForDir(ips, DialDirectionFromContext(ctx), time.Now()), nil
}

func finishTCPConn(conn net.Conn, nodelay bool) (*net.TCPConn, error) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("failed to convert net.Conn to *net.TCPConn")
	}

	if !nodelay {
		if err := tcpConn.SetNoDelay(false); err != nil {
			tcpConn.Close()
			return nil, fmt.Errorf("failed to set TCP_NODELAY to %v: %w", nodelay, err)
		}
	}

	return tcpConn, nil
}

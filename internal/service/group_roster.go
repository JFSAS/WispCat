package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/JFSAS/wispcat/internal/protocol"
	"github.com/JFSAS/wispcat/pkg/bot"
)

type groupRosterRequest struct {
	ctx     context.Context
	account string
	room    []byte
	epoch   uint64
	result  chan groupRosterResult
}

type groupRosterResult struct {
	roster protocol.GroupRoster
	err    error
}

func (a BotAdapter) CurrentGroupRoster(ctx context.Context, account, conversation string) (int, []string, error) {
	s := a.Service
	s.mu.RLock()
	if !s.mediaScopeLocked() || s.data.Binding != account {
		s.mu.RUnlock()
		return 0, nil, bot.ErrScope
	}
	if s.state != "connected" || s.mode != "online" {
		s.mu.RUnlock()
		return 0, nil, bot.ErrUnavailable
	}
	epoch := s.modeEpoch
	var room []byte
	if s.history != nil {
		row, peer, err := s.history.conversation(account, conversation)
		if err != nil || row.Unavailable || row.Kind != "group" {
			s.mu.RUnlock()
			if err != nil {
				return 0, nil, err
			}
			return 0, nil, bot.ErrNotFound
		}
		room = peer
	} else {
		room = bytes.Clone(s.groupRoomsLocked()[conversation])
	}
	s.mu.RUnlock()
	if !protocol.IsGroup(room) {
		return 0, nil, bot.ErrNotFound
	}

	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	req := groupRosterRequest{ctx: ctx, account: account, room: room, epoch: epoch, result: make(chan groupRosterResult, 1)}
	select {
	case s.groupRosterRequests <- req:
		s.signal()
	default:
		return 0, nil, bot.ErrUnavailable
	}
	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case result := <-req.result:
		if result.err != nil {
			return 0, nil, result.err
		}
		sort.Strings(result.roster.Names)
		return result.roster.Count, result.roster.Names, nil
	}
}

// The regular account worker owns the authenticated client and its sequence.
// A failed roster read never enters the account reauthentication loop.
func (s *Service) serveGroupRoster(worker context.Context, epoch uint64) {
	select {
	case req := <-s.groupRosterRequests:
		s.mu.RLock()
		valid := s.modeEpoch == req.epoch && epoch == req.epoch && s.mediaScopeLocked() && s.data.Binding == req.account && s.state == "connected"
		s.mu.RUnlock()
		if !valid {
			req.result <- groupRosterResult{err: bot.ErrScope}
			return
		}
		if err := req.ctx.Err(); err != nil {
			req.result <- groupRosterResult{err: err}
			return
		}
		call, cancel := context.WithCancel(worker)
		stop := context.AfterFunc(req.ctx, cancel)
		roster, err := s.client.GroupRoster(call, req.room)
		stop()
		cancel()
		s.mu.RLock()
		stillValid := s.modeEpoch == epoch && s.mediaScopeLocked() && s.data.Binding == req.account
		s.mu.RUnlock()
		if !stillValid {
			req.result <- groupRosterResult{err: bot.ErrScope}
			return
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			var upstream *protocol.Error
			if errors.As(err, &upstream) {
				slog.Warn("WeChat group roster read failed", "category", upstream.Category, "code", upstream.Code)
			} else {
				slog.Warn("WeChat group roster read failed", "error_type", fmt.Sprintf("%T", err))
			}
		}
		req.result <- groupRosterResult{roster: roster, err: err}
	default:
	}
}
